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

	mu       sync.Mutex
	reserved bool
	skip     bool
	pending  *rewarmRequest
	scope    [32]byte
	model    string
	id       string
	history  []byte
}

type rewarmRequest struct {
	job     *rewarmJob
	payload map[string]json.RawMessage
	scope   [32]byte
	model   string
	input   []byte
	output  []byte
	size    int
}

func (s *rewarmSocket) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.abandon()
	if s.reserved {
		s.gateway.rewarm.releaseHistory()
	}
}

// abandon clears the chain whenever ownership of the next delta is uncertain.
func (s *rewarmSocket) abandon() {
	if s.pending != nil {
		s.pending.job.finish(nil)
		s.pending = nil
	}
	s.history = nil
	s.id = ""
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
	var job *rewarmJob
	scope, identified := rewarmID(s.request, s.up, payload)
	real := !isPrewarm(payload)
	if hasJSONValue(payload["stream_id"]) || !s.reserved {
		if identified && real {
			s.gateway.rewarm.begin(scope, CacheRewarmConfig{})
		}
		return
	}
	if identified && real {
		job = s.gateway.startRewarm(s.up, scope, payload)
	}
	if s.skip || s.pending != nil {
		// Codex sends one request at a time on its unnamed lane.
		s.skip = true
		s.abandon()
		job.finish(nil)
		return
	}
	var model, parent string
	_ = json.Unmarshal(payload["model"], &model)
	input, array := arrayItems(payload["input"])
	if !hasJSONValue(payload["input"]) {
		array = true
	}
	if !identified || !array || size > rewarmBodyLimit || hasJSONValue(payload["conversation"]) {
		s.abandon()
		job.finish(nil)
		return
	}
	if hasJSONValue(payload["previous_response_id"]) {
		if json.Unmarshal(payload["previous_response_id"], &parent) != nil || parent == "" ||
			parent != s.id || scope != s.scope || model != s.model || len(s.history)+size+1 > rewarmBodyLimit {
			s.abandon()
			job.finish(nil)
			return
		}
		input = appendItems(s.history, input)
		size += len(s.history) + 1
	}
	s.history = nil
	s.id = ""
	delete(payload, "input")
	delete(payload, "previous_response_id")
	s.pending = &rewarmRequest{job: job, payload: payload, scope: scope, model: model, input: input, size: size}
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
	if len(data) > rewarmBodyLimit {
		s.abandon()
		return
	}
	var event struct {
		Type     string          `json:"type"`
		StreamID json.RawMessage `json:"stream_id"`
		Item     json.RawMessage `json:"item"`
		Response struct {
			ID     string          `json:"id"`
			Output json.RawMessage `json:"output"`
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
		if pending.job != nil {
			input := make([]byte, 0, len(pending.input)+2)
			input = append(input, '[')
			input = append(input, pending.input...)
			pending.payload["input"] = append(input, ']')
			pending.job.finish(s.gateway.rewarmPing(s.request, s.up, pending.payload))
		}
		output := pending.output
		if len(output) == 0 {
			output, _ = arrayItems(event.Response.Output)
		}
		if event.Response.ID != "" && len(event.Response.ID) <= 256 &&
			len(pending.input)+len(output)+1 <= rewarmBodyLimit {
			s.scope, s.model, s.id = pending.scope, pending.model, event.Response.ID
			s.history = appendItems(pending.input, output)
		}
	case "response.failed", "response.incomplete", "error":
		s.abandon()
	}
}
