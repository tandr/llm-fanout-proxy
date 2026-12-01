package gateway

import (
	"bytes"
	"encoding/json"
	"net/http"
	"sync/atomic"
)

type rewarmWindow struct {
	ContextID string  `json:"context_window_id"`
	Number    *uint64 `json:"window_number"`
}

type rewarmActivity struct {
	rewarmWindow
	ThreadID    string `json:"thread_id"`
	SessionID   string `json:"session_id"`
	RequestKind string `json:"request_kind"`
	TurnTrigger string `json:"turn_trigger"`
}

func (a rewarmActivity) compacts(input json.RawMessage) bool {
	if a.RequestKind == "compaction" {
		return true
	}
	if !bytes.Contains(input, []byte(`"compaction_trigger"`)) {
		return false
	}
	decoder := json.NewDecoder(bytes.NewReader(input))
	if token, _ := decoder.Token(); token != json.Delim('[') {
		return false
	}
	for decoder.More() {
		var item struct{ Type string }
		if decoder.Decode(&item) != nil {
			return false
		}
		if item.Type == "compaction_trigger" {
			return true
		}
	}
	return false
}

func (a rewarmActivity) maintenance(payload map[string]json.RawMessage) bool {
	return a.TurnTrigger == "cache_keepalive" || a.RequestKind == "prewarm" || isPrewarm(payload)
}

// Superseded reports an old window when both requests identify it.
func (w rewarmWindow) superseded(by rewarmWindow) bool {
	return (w.Number != nil && by.Number != nil && *w.Number <= *by.Number) ||
		(w.ContextID != "" && w.ContextID == by.ContextID)
}

func (w rewarmWindow) differs(other rewarmWindow) bool {
	return (w.Number != nil && other.Number != nil && *w.Number != *other.Number) ||
		(w.ContextID != "" && other.ContextID != "" && w.ContextID != other.ContextID)
}

type rewarmOutput struct {
	Output json.RawMessage `json:"output"`
	Usage  struct {
		OutputTokens int `json:"output_tokens"`
	} `json:"usage"`
}

func (o rewarmOutput) generated() bool {
	items, _ := arrayItems(o.Output)
	return len(items) > 0 || o.Usage.OutputTokens > 0
}

type rewarmHistory struct {
	key    [32]byte
	window rewarmWindow
	stale  atomic.Bool
}

type rewarmCompaction struct {
	key    [32]byte
	window rewarmWindow
}

func (m *rewarmManager) windowBlocked(key [32]byte, window rewarmWindow) bool {
	for _, entry := range m.compactions {
		if entry.key == key {
			return window.superseded(entry.window)
		}
	}
	return false
}

func (m *rewarmManager) invalidate(key [32]byte, window rewarmWindow) {
	m.mu.Lock()
	defer m.mu.Unlock()

	// An older background compaction can arrive after a newer window has sampled.
	if job := m.jobs[key]; job != nil &&
		(job.window.Number == nil || window.Number == nil || *job.window.Number <= *window.Number) {
		job.remove()
	}
	for history := range m.histories {
		if history.key == key &&
			(history.window.Number == nil || window.Number == nil || *history.window.Number <= *window.Number) {
			history.stale.Store(true)
		}
	}
	if window.ContextID == "" && window.Number == nil {
		return
	}
	for i := range m.compactions {
		entry := &m.compactions[i]
		if entry.key == key {
			if !window.superseded(entry.window) {
				entry.window = window
			}
			return
		}
	}
	m.compactions[m.nextCompaction] = rewarmCompaction{key: key, window: window}
	m.nextCompaction = (m.nextCompaction + 1) % len(m.compactions)
}

func (g *Gateway) compactResponses(r *http.Request, body []byte) {
	if !g.rewarmEnabled(nil) {
		return
	}
	// The native endpoint also accepts opaque bodies. Preserve them even when only
	// the ordinary HTTP headers identify their conversation.
	var payload map[string]json.RawMessage
	_ = json.Unmarshal(body, &payload)
	key, identified, activity := rewarmID(r, nil, payload)
	if identified {
		g.rewarm.invalidate(key, activity.rewarmWindow)
	}
}
