package gateway

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func compactActivity(kind, trigger string, window uint64) wsObject {
	turn, _ := json.Marshal(wsObject{
		"request_kind": kind, "turn_trigger": trigger, "window_number": window,
	})
	return wsObject{"thread_id": "thread", "x-codex-turn-metadata": string(turn)}
}

func compactRequest(t *testing.T, g *Gateway, path, auth string, body wsObject) *httptest.ResponseRecorder {
	t.Helper()
	data, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, codexPath+path, strings.NewReader(string(data)))
	req.Header.Set("Authorization", "Bearer "+auth)
	req.Header.Set("X-Litellm-Api-Key", "gateway-secret")
	req.Header.Set("Thread-Id", "thread")
	req.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	g.ServeHTTP(response, req)
	return response
}

func TestCacheRewarmHTTPCompactionInvalidatesIdleSchedule(t *testing.T) {
	for _, route := range []string{"native_endpoint", "native_metadata_header", "compatible_trigger"} {
		t.Run(route, func(t *testing.T) {
			incoming := make(chan wsObject, 12)
			handler := func(w http.ResponseWriter, r *http.Request) {
				body := decodeObject(t, r)
				incoming <- body
				if r.URL.Path == codexPath+"/responses/compact" {
					w.WriteHeader(http.StatusAccepted)
					_, _ = io.WriteString(w, "compaction forwarded")
					return
				}
				const generated = `{"type":"response.completed","response":{"usage":{"output_tokens":1}}}`
				const empty = `{"type":"response.completed","response":{"output":[],"usage":{"output_tokens":0}}}`
				w.Header().Set("Content-Type", "text/event-stream")
				if body["input"] == "zero" {
					_, _ = io.WriteString(w, "data: "+empty+"\n\n")
				} else {
					_, _ = io.WriteString(w, "data: "+generated+"\n\n")
				}
			}
			g, _, _ := setup(t, handler, handler, "responses")
			cfg := rewarmConfig(time.Minute, 2)
			g.config.Native.CacheRewarm = cfg
			g.providers["vendor"].config.CacheRewarm = cfg
			timers := recordRewarmTimers(&g.rewarm)
			model := "test"
			if route == "compatible_trigger" {
				model = "vendor/test"
			}
			turn := func(auth string, input any, trigger string, window uint64) {
				t.Helper()
				w := compactRequest(t, g, "/responses", auth, wsObject{
					"model": model, "input": input, "client_metadata": compactActivity("turn", trigger, window),
				})
				if w.Code != http.StatusOK {
					t.Fatal(w.Code, w.Body.String())
				}
				<-incoming
			}
			turn("target", "old prompt", "", 7)
			target := nextRewarmTimer(t, timers)
			turn("other", "another credential", "", 7)
			other := nextRewarmTimer(t, timers)

			compact := wsObject{"model": model, "input": "old prompt", "client_metadata": compactActivity("compaction", "", 7)}
			path := "/responses"
			switch route {
			case "native_endpoint":
				path = "/responses/compact"
				compact["client_metadata"] = compactActivity("", "", 7)
			case "native_metadata_header":
				delete(compact, "client_metadata")
			case "compatible_trigger":
				compact["client_metadata"] = compactActivity("", "", 7)
				compact["input"] = []wsObject{{"type": "compaction_trigger"}}
			}

			var w *httptest.ResponseRecorder
			if route == "native_metadata_header" {
				data, _ := json.Marshal(compact)
				r := httptest.NewRequest(http.MethodPost, codexPath+path, strings.NewReader(string(data)))
				r.Header.Set("Authorization", "Bearer target")
				r.Header.Set("X-Litellm-Api-Key", "gateway-secret")
				r.Header.Set("X-Codex-Turn-Metadata", `{"request_kind":"compaction","thread_id":"thread","window_number":7}`)
				w = httptest.NewRecorder()
				g.ServeHTTP(w, r)
			} else {
				w = compactRequest(t, g, path, "target", compact)
			}
			if path == "/responses/compact" {
				if w.Code != http.StatusAccepted || w.Body.String() != "compaction forwarded" {
					t.Fatal(w.Code, w.Body.String())
				}
			} else if w.Code != http.StatusOK {
				t.Fatal(w.Code, w.Body.String())
			}
			if body := <-incoming; body["model"] != "test" {
				t.Fatalf("compaction was not forwarded: %v", body)
			}
			if !target.stopped.Load() || other.stopped.Load() {
				t.Fatal("compaction did not invalidate exactly the matching credential")
			}
			target.run()

			turn("target", "client keepalive", "cache_keepalive", 8)
			turn("target", "zero", "", 8)
			turn("target", "late old-window sample", "", 7)
			if len(timers) != 0 {
				t.Fatal("compaction, maintenance, or old-window work armed a timer")
			}
			turn("target", []wsObject{{"type": "compaction", "encrypted_content": "summary"}}, "", 8)
			nextRewarmTimer(t, timers)
			if other.stopped.Load() {
				t.Fatal("another credential was invalidated by the new sample")
			}
		})
	}
}

func TestCacheRewarmCompactionBlocksOldWebSocketHistoryAndCompletion(t *testing.T) {
	g, _, _ := setup(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}, nil, "")
	g.config.Native.CacheRewarm = rewarmConfig(time.Minute, 2)
	timers := recordRewarmTimers(&g.rewarm)
	request := httptest.NewRequest(http.MethodGet, codexPath+"/responses", nil)
	request.Header.Set("Authorization", "Bearer target")
	baseline := rewarmSocket{gateway: g, request: request}
	defer baseline.close()
	inFlight := rewarmSocket{gateway: g, request: request}
	defer inFlight.close()
	compactor := rewarmSocket{gateway: g, request: request}
	defer compactor.close()

	frame := func(activity wsObject, input any, parent string) map[string]json.RawMessage {
		t.Helper()
		data := wsObject{"model": "test", "input": input, "client_metadata": activity}
		if parent != "" {
			data["previous_response_id"] = parent
		}
		wire, err := json.Marshal(data)
		if err != nil {
			t.Fatal(err)
		}
		var payload map[string]json.RawMessage
		if err := json.Unmarshal(wire, &payload); err != nil {
			t.Fatal(err)
		}
		return payload
	}
	complete := func(s *rewarmSocket, id string) {
		t.Helper()
		data, _ := json.Marshal(wsObject{"type": "response.completed", "response": wsObject{
			"id": id, "usage": wsObject{"output_tokens": 1},
		}})
		s.event(data)
	}
	old := compactActivity("turn", "", 7)
	newWindow := compactActivity("turn", "", 8)
	input := []wsObject{{"type": "message", "content": "prompt"}}
	baseline.create(frame(old, input, ""), 100)
	complete(&baseline, "old-prefix")
	nextRewarmTimer(t, timers)
	inFlight.create(frame(old, input, ""), 100)
	compactor.create(frame(compactActivity("compaction", "", 7), []wsObject{{"type": "compaction_trigger"}}, ""), 100)
	complete(&compactor, "compaction")
	complete(&inFlight, "late-response")
	baseline.create(frame(old, input, "old-prefix"), 100)
	complete(&baseline, "late-delta")
	if len(timers) != 0 || len(inFlight.history) != 0 || len(baseline.history) != 0 {
		t.Fatal("old completion or delta restored the compacted prefix")
	}

	baseline.create(frame(compactActivity("turn", "cache_keepalive", 8), input, ""), 100)
	complete(&baseline, "keepalive")
	if len(timers) != 0 || len(baseline.history) != 0 {
		t.Fatal("client keepalive replaced compacted history")
	}
	baseline.create(frame(newWindow, input, ""), 100)
	baseline.event([]byte(`{"type":"response.completed","response":{"id":"zero","output":[],"usage":{"output_tokens":0}}}`))
	if len(timers) != 0 {
		t.Fatal("zero-output completion armed a timer")
	}
	baseline.create(frame(newWindow, []wsObject{{"type": "compaction", "encrypted_content": "summary"}}, ""), 100)
	complete(&baseline, "fresh")
	fresh := nextRewarmTimer(t, timers)
	inFlight.create(frame(old, input, "unknown old parent"), 100)
	complete(&inFlight, "old-delta")
	if fresh.stopped.Load() {
		t.Fatal("old-window delta cancelled the newer timer")
	}

	baseline.create(frame(newWindow, input, "unresolved parent"), 100)
	complete(&baseline, "unresolved")
	if !fresh.stopped.Load() || len(timers) != 0 {
		t.Fatal("unresolved current-window delta left its old timer armed")
	}
	// Keepalive postpones an idle timer without making its response a rewarm parent.
	baseline.create(frame(newWindow, input, ""), 100)
	complete(&baseline, "before-keepalive")
	nextRewarmTimer(t, timers)
	baseline.create(frame(compactActivity("turn", "cache_keepalive", 8), input, ""), 100)
	complete(&baseline, "keepalive-parent")
	postponed := nextRewarmTimer(t, timers)
	baseline.create(frame(newWindow, input, "keepalive-parent"), 100)
	complete(&baseline, "after-keepalive")
	postponed.run()
	if !postponed.stopped.Load() || len(timers) != 0 {
		t.Fatal("delta following client keepalive left its old timer armed")
	}

	baseline.create(frame(newWindow, input, ""), 100)
	complete(&baseline, "before-overlap")
	nextRewarmTimer(t, timers)
	inFlight.create(frame(compactActivity("turn", "cache_keepalive", 8), input, ""), 100)
	postponed = nextRewarmTimer(t, timers)
	inFlight.create(frame(newWindow, input, "overlapping-parent"), 100)
	postponed.run()
	if !postponed.stopped.Load() || len(timers) != 0 {
		t.Fatal("overlapping current-window delta left its old timer armed")
	}

	baseline.create(frame(newWindow, input, ""), 100)
	complete(&baseline, "fresh")
	fresh = nextRewarmTimer(t, timers)
	// A late request from a captured background window cannot invalidate newer work.
	compactor.create(frame(compactActivity("compaction", "", 7), input, ""), 100)
	complete(&compactor, "late-background-compaction")
	if fresh.stopped.Load() {
		t.Fatal("late background compaction invalidated a newer window")
	}

	opaque := httptest.NewRequest(http.MethodPost, codexPath+"/responses/compact", strings.NewReader("opaque body"))
	opaque.Header.Set("Authorization", "Bearer target")
	opaque.Header.Set("X-Litellm-Api-Key", "gateway-secret")
	opaque.Header.Set("Thread-Id", "thread")
	response := httptest.NewRecorder()
	g.ServeHTTP(response, opaque)
	if response.Code != http.StatusAccepted || !fresh.stopped.Load() {
		t.Fatal("opaque HTTP compaction did not invalidate the WebSocket sample")
	}
	baseline.create(frame(newWindow, input, "fresh"), 100)
	complete(&baseline, "opaque-late-delta")
	if len(timers) != 0 || len(baseline.history) != 0 {
		t.Fatal("WebSocket delta reused a prefix after opaque HTTP compaction")
	}
}

func TestCacheRewarmCompactionCancelsPingWithoutResurrection(t *testing.T) {
	m := new(rewarmManager)
	t.Cleanup(m.close)
	timers := recordRewarmTimers(m)
	key := [32]byte{1}
	window := rewarmWindow{ContextID: "old"}
	started, finished := make(chan struct{}), make(chan struct{})
	m.begin(key, rewarmConfig(time.Minute, 2), window, nil).finish(func(ctx context.Context) bool {
		close(started)
		<-ctx.Done()
		// The transport can report success if cancellation raced an upstream response.
		return true
	})
	timer := nextRewarmTimer(t, timers)
	go func() {
		timer.run()
		close(finished)
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("the ping did not start")
	}
	m.invalidate(key, window)
	select {
	case <-finished:
	case <-time.After(2 * time.Second):
		t.Fatal("compaction did not cancel the in-flight ping")
	}
	if len(timers) != 0 || m.begin(key, rewarmConfig(time.Minute, 2), window, nil) != nil {
		t.Fatal("an invalidated ping or old window restarted the job")
	}
}
