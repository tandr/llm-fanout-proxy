package gateway

import (
	"bytes"
	"encoding/json"
	"net/http"
	"sync"
)

type rewarmSocket struct {
	gateway *Gateway
	request *http.Request
	up      *upstream

	mu      sync.Mutex
	prefix  *rewarmHistory
	skip    bool
	pending *rewarmRequest
	model   string
	id      string
	history []byte
}

type rewarmRequest struct {
	job     *rewarmJob
	payload map[string]json.RawMessage
	model   string
	input   []byte
	output  []byte
	size    int
}

func (s *rewarmSocket) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.abandon()
}

// abandon clears the chain whenever ownership of the next delta is uncertain.
func (s *rewarmSocket) abandon() {
	if s.pending != nil {
		s.pending.job.finish(nil)
		s.pending = nil
	}
	s.history = nil
	s.id = ""
	if s.prefix != nil {
		s.gateway.rewarm.releaseHistory(s.prefix)
		s.prefix = nil
	}
}

func arrayItems(raw json.RawMessage) ([]byte, bool) {
	raw = bytes.TrimSpace(raw)
	if len(raw) < 2 || raw[0] != '[' {
		return nil, false
	}
	return bytes.TrimSpace(raw[1 : len(raw)-1]), true
}

func appendItems(dst, src []byte) []byte {
	if len(src) == 0 {
		return dst
	}
	if len(dst) != 0 {
		dst = append(dst, ',')
	}
	return append(dst, src...)
}

func (s *rewarmSocket) create(payload map[string]json.RawMessage, size int) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	scope, identified, activity := rewarmID(s.request, s.up, payload)
	window := activity.rewarmWindow
	named := hasJSONValue(payload["stream_id"])
	if activity.compacts(payload["input"]) {
		if identified {
			s.gateway.rewarm.invalidate(scope, window)
		}
		if !named {
			s.abandon()
			s.pending = &rewarmRequest{}
		}
		return
	}
	real := !activity.maintenance(payload)
	if identified && !real {
		s.gateway.rewarm.touch(scope, window)
	}
	delta := hasJSONValue(payload["previous_response_id"])
	var parent string
	var parentPrefix *rewarmHistory
	if delta {
		_ = json.Unmarshal(payload["previous_response_id"], &parent)
		if parent != "" && parent == s.id && s.prefix != nil && scope == s.prefix.key && !window.differs(s.prefix.window) {
			parentPrefix = s.prefix
			if window.Number == nil {
				window.Number = parentPrefix.window.Number
			}
			if window.ContextID == "" {
				window.ContextID = parentPrefix.window.ContextID
			}
		}
	}
	cancelIdle := func() {
		if identified && real {
			// An unstamped request can still name a parent already invalidated by compaction.
			var history *rewarmHistory
			if activity.Number == nil && activity.ContextID == "" {
				history = parentPrefix
			}
			s.gateway.rewarm.begin(scope, CacheRewarmConfig{}, window, history)
		}
	}
	if named {
		cancelIdle()
		return
	}
	if s.skip || s.pending != nil {
		// Codex sends one request at a time on its unnamed lane.
		cancelIdle()
		s.skip = true
		s.abandon()
		return
	}
	if s.prefix != nil && s.prefix.stale.Load() {
		s.abandon()
	}
	if !real && (s.id != "" || activity.TurnTrigger == "cache_keepalive") {
		// Client maintenance can keep the latest real response as the baseline.
		s.pending = &rewarmRequest{}
		return
	}

	var model string
	_ = json.Unmarshal(payload["model"], &model)
	policy := s.gateway.modelRewarm(s.up, model)
	input, array := arrayItems(payload["input"])
	if !hasJSONValue(payload["input"]) {
		array = true
	}
	if !identified || !policy.enabled() || !array || size > rewarmBodyLimit || hasJSONValue(payload["conversation"]) {
		cancelIdle()
		s.abandon()
		s.pending = &rewarmRequest{}
		return
	}
	if delta {
		if s.prefix == nil || parentPrefix == nil || model != s.model || len(s.history)+size+1 > rewarmBodyLimit {
			cancelIdle()
			s.abandon()
			s.pending = &rewarmRequest{}
			return
		}
		input = appendItems(s.history, input)
		size += len(s.history) + 1
	} else {
		s.abandon()
		s.prefix = s.gateway.rewarm.reserveHistory(scope, window)
	}
	if s.prefix == nil {
		cancelIdle()
		s.pending = &rewarmRequest{}
		return
	}
	var job *rewarmJob
	if real {
		job = s.gateway.rewarm.begin(scope, policy, window, s.prefix)
	}
	s.history = nil
	s.id = ""
	delete(payload, "input")
	delete(payload, "previous_response_id")
	s.pending = &rewarmRequest{job: job, payload: payload, model: model, input: input, size: size}
}

func (s *rewarmSocket) event(data []byte) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	pending := s.pending
	if pending == nil {
		return
	}
	if pending.payload != nil && s.prefix.stale.Load() {
		s.abandon()
		pending = &rewarmRequest{}
		s.pending = pending
	}
	if pending.payload == nil {
		var event struct {
			Type     string          `json:"type"`
			StreamID json.RawMessage `json:"stream_id"`
		}
		if json.Unmarshal(data, &event) == nil && !hasJSONValue(event.StreamID) {
			switch event.Type {
			case "response.completed", "response.failed", "response.incomplete", "error":
				s.pending = nil
			}
		}
		return
	}
	if len(data) > rewarmBodyLimit {
		s.abandon()
		return
	}
	var event struct {
		Type     string          `json:"type"`
		StreamID json.RawMessage `json:"stream_id"`
		Item     json.RawMessage `json:"item"`
		Response struct {
			ID string `json:"id"`
			rewarmOutput
		} `json:"response"`
	}
	if json.Unmarshal(data, &event) != nil {
		s.abandon()
		return
	}
	if hasJSONValue(event.StreamID) {
		return
	}
	switch event.Type {
	case "response.output_item.done":
		if !hasJSONValue(event.Item) || pending.size+len(pending.output)+len(event.Item)+1 > rewarmBodyLimit {
			s.abandon()
			return
		}
		pending.output = appendItems(pending.output, event.Item)
	case "response.completed":
		s.pending = nil
		if pending.job != nil && (len(pending.output) != 0 || event.Response.generated()) {
			input := make([]byte, 0, len(pending.input)+2)
			input = append(input, '[')
			input = append(input, pending.input...)
			pending.payload["input"] = append(input, ']')
			pending.job.finish(s.gateway.rewarmPing(s.request, s.up, pending.payload))
		} else {
			pending.job.finish(nil)
		}
		output := pending.output
		if len(output) == 0 {
			output, _ = arrayItems(event.Response.Output)
		}
		if event.Response.ID != "" && len(event.Response.ID) <= 256 &&
			len(pending.input)+len(output)+1 <= rewarmBodyLimit {
			s.model, s.id = pending.model, event.Response.ID
			s.history = appendItems(pending.input, output)
		}
	case "response.failed", "response.incomplete", "error":
		s.abandon()
	}
}
