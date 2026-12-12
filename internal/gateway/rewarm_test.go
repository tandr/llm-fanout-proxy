package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func rewarmConfig(interval time.Duration, maxPings int) CacheRewarmConfig {
	return CacheRewarmConfig{Interval: &interval, MaxPings: &maxPings}
}

func TestCacheRewarmConfig(t *testing.T) {
	p := filepath.Join(t.TempDir(), "fanout.yaml")
	config := `api_key_env: KEY
native:
  cache_rewarm:
    interval: 4m
    max_pings: 3
  model_overrides:
    - pattern: private*
      cache_rewarm:
        max_pings: 0
    - pattern: gpt-*
      cache_rewarm:
        interval: 45m
providers:
  - prefix: vendor
    base_url: https://example.test/v1
    api_key_env: VENDOR_KEY
    protocol: responses
    cache_rewarm:
      interval: 5m
    model_overrides:
      - pattern: upstream
        cache_rewarm:
          max_pings: 2
`
	if err := os.WriteFile(p, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(p)
	if err != nil {
		t.Fatal(err)
	}
	native := cfg.Native
	for _, tc := range []struct {
		model    string
		interval time.Duration
		maxPings int
	}{{"private-a", 4 * time.Minute, 0}, {"gpt-a", 45 * time.Minute, 3}, {"other", 4 * time.Minute, 3}} {
		resolved := native.CacheRewarm.forModel(native.ModelOverrides, tc.model)
		if *resolved.Interval != tc.interval || *resolved.MaxPings != tc.maxPings {
			t.Errorf("%s: interval %s max_pings %d", tc.model, *resolved.Interval, *resolved.MaxPings)
		}
	}
	up := cfg.Providers[0]
	resolved := up.CacheRewarm.forModel(up.ModelOverrides, "upstream")
	if *resolved.Interval != 5*time.Minute || *resolved.MaxPings != 2 || up.CacheRewarm.enabled() {
		t.Fatalf("unexpected external rewarm: %+v", resolved)
	}
	cfg.Providers[0].Protocol = "chat_completions"
	if err := cfg.Validate(); err == nil {
		t.Fatal("enabled rewarm accepted for Chat Completions")
	}
	cfg.Native.CacheRewarm = rewarmConfig(0, 1)
	if err := cfg.Validate(); err == nil {
		t.Fatal("enabled rewarm accepted with zero interval")
	}
}

func isTestPrewarm(body wsObject) bool {
	options, _ := body["prompt_cache_options"].(map[string]any)
	return options["prewarm"] == true
}

func nextRewarm(t *testing.T, ch <-chan wsObject) wsObject {
	t.Helper()
	select {
	case b := <-ch:
		return b
	case <-time.After(2 * time.Second):
		t.Fatal("missing cache prewarm")
		return nil
	}
}

func assertNoRewarm(t *testing.T, ch <-chan wsObject) {
	t.Helper()
	select {
	case b := <-ch:
		t.Fatalf("unexpected cache prewarm: %v", b)
	case <-time.After(60 * time.Millisecond):
	}
}

func TestCacheRewarmExternalHTTP(t *testing.T) {
	pings := make(chan wsObject, 8)
	g, _, _ := setup(t, func(http.ResponseWriter, *http.Request) { t.Error("unexpected native route") }, func(w http.ResponseWriter, r *http.Request) {
		body := decodeObject(t, r)
		if r.Header.Get("Authorization") != "Bearer provider-secret" || r.Header.Get("ChatGPT-Account-ID") != "" ||
			r.URL.Path != "/v1/responses" || r.URL.RawQuery != "x=1" {
			t.Errorf("wrong external Responses request")
		}
		if isTestPrewarm(body) {
			pings <- body
			_, _ = io.WriteString(w, `{"status":"completed","output":[]}`)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"output_tokens\":1}}}\n")
		w.(http.Flusher).Flush()
		_, _ = io.WriteString(w, "\n")
	}, "responses")
	g.providers["vendor"].config.CacheRewarm = rewarmConfig(10*time.Millisecond, 2)
	path := codexPath + "/responses?x=1"
	body := `{"model":"vendor/actual-model","input":"full prompt","stream":true,"store":true,"client_metadata":{"thread_id":"conversation"},"prompt_cache_key":"keep","prompt_cache_options":{"ttl":"12h"}}`
	if w := request(t, g, http.MethodPost, path, body); w.Code != http.StatusOK {
		t.Fatal(w.Code, w.Body.String())
	}
	for range 2 {
		warm := nextRewarm(t, pings)
		opts := warm["prompt_cache_options"].(map[string]any)
		if warm["model"] != "actual-model" || warm["input"] != "full prompt" || warm["stream"] != false ||
			warm["store"] != false || warm["prompt_cache_key"] != "keep" || opts["ttl"] != "12h" {
			t.Errorf("prewarm changed the model or prompt settings: %v", warm)
		}
	}
	assertNoRewarm(t, pings)
	ineligible := `{"model":"vendor/actual-model","input":"only delta","previous_response_id":"opaque","client_metadata":{"thread_id":"conversation"}}`
	if w := request(t, g, http.MethodPost, path, ineligible); w.Code != http.StatusOK {
		t.Fatal(w.Code, w.Body.String())
	}
	assertNoRewarm(t, pings)
}

func TestCacheRewarmNativeWebSocket(t *testing.T) {
	pings := make(chan wsObject, 8)
	var connections atomic.Int32
	g, _, _ := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer native-secret" || r.Header.Get("ChatGPT-Account-ID") != "account" ||
			r.Header.Get("X-Litellm-Api-Key") != "" || r.URL.RawQuery != "test=1" {
			t.Errorf("wrong native Responses request")
		}
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.CloseNow()
		clientConnection := connections.Add(1) == 1
		for n := 0; ; n++ {
			raw, err := wsRead(r.Context(), conn)
			if err != nil {
				return
			}
			var body wsObject
			_ = json.Unmarshal(raw, &body)
			if !clientConnection {
				if n != 0 || body["type"] != "response.create" || body["generate"] != false ||
					body["store"] != false || isTestPrewarm(body) {
					t.Errorf("unexpected native prewarm wire request: %s", raw)
				}
				pings <- body
				_ = wsWrite(r.Context(), conn, []byte(`{"type":"response.completed","response":{"id":"ping","output":[]}}`))
				return
			}
			if n > 0 && (body["generate"] == false || isTestPrewarm(body)) {
				t.Error("proxy wrote a prewarm into the client's response chain")
			}
			if n > 0 && n <= 2 && (body["previous_response_id"] != fmt.Sprint(n-1) || len(body["input"].([]any)) != 1) {
				t.Errorf("proxy modified an incremental client request: %s", raw)
			}
			if n == 1 {
				_ = wsWrite(r.Context(), conn, []byte(`{"type":"response.output_item.done","item":{"type":"message","role":"assistant","content":"answer"}}`))
			}
			outputTokens := 0
			if n > 0 {
				outputTokens = 1
			}
			_ = wsWrite(r.Context(), conn, []byte(fmt.Sprintf(`{"type":"response.completed","response":{"id":"%d","output":[],"usage":{"output_tokens":%d}}}`, n, outputTokens)))
		}
	}, nil, "")
	g.config.Native.ModelOverrides = []ModelOverride{{
		Pattern: "native-model", Daybreak: daybreakEnabled, CacheRewarm: rewarmConfig(10*time.Millisecond, 1),
	}}
	g.daybreakCatalog.remember(daybreakCaller(nil, http.Header{"Authorization": {"Bearer native-secret"}, "Chatgpt-Account-Id": {"account"}, "Cookie": {"private-cookie"}}), map[string][]string{"native-model": {daybreakBlue}})
	c := openWS(t, g)
	newCreate := func(input, parent string) wsObject {
		event := wsObject{"type": "response.create", "model": "chatgpt/native-model", "input": []any{wsObject{"type": "message", "role": "user", "content": input}},
			"client_metadata": wsObject{"thread_id": "session"}}
		if parent != "" {
			event["previous_response_id"] = parent
		}
		return event
	}
	bootstrap := newCreate("initial input", "")
	bootstrap["generate"] = false
	sendWS(t, c, bootstrap)
	terminalWS(t, c)
	sendWS(t, c, newCreate("delta", "0"))
	terminalWS(t, c)
	first := nextRewarm(t, pings)
	if _, ok := first["prompt_cache_options"]; ok {
		t.Error("native prewarm injected prompt cache options")
	}
	want := []any{
		wsObject{"type": "message", "role": "user", "content": "initial input"},
		wsObject{"type": "message", "role": "user", "content": "delta"},
	}
	if !reflect.DeepEqual(first["input"], want) || first["previous_response_id"] != nil || first["generate"] != false ||
		first["model"] != "native-model" || !reflect.DeepEqual(first["access_programs"], wsObject{"cyber": "daybreak_blue"}) {
		t.Errorf("bad native prewarm: %v", first)
	}

	next := newCreate("next delta", "1")
	next["prompt_cache_options"] = wsObject{"ttl": "12h"}
	sendWS(t, c, next)
	terminalWS(t, c)
	second := nextRewarm(t, pings)
	if !reflect.DeepEqual(second["prompt_cache_options"], next["prompt_cache_options"]) {
		t.Errorf("native prewarm changed the incoming cache options: %v", second["prompt_cache_options"])
	}
	want = append(want, wsObject{"type": "message", "role": "assistant", "content": "answer"},
		wsObject{"type": "message", "role": "user", "content": "next delta"})
	if !reflect.DeepEqual(second["input"], want) {
		t.Errorf("prewarm lost incremental history: %v", second)
	}

	assertWebSocketIngress(t, g, 3, 1)
	bad := newCreate("unresolved delta", "unknown")
	sendWS(t, c, bad)
	terminalWS(t, c)
	assertNoRewarm(t, pings)
}

func TestCacheRewarmResetIsolatedByAuth(t *testing.T) {
	m := new(rewarmManager)
	t.Cleanup(m.close)
	r := httptest.NewRequest(http.MethodPost, codexPath+"/responses", nil)
	r.Header.Set("Thread-Id", "thread")
	r.Header.Set("Authorization", "Bearer first")
	first, ok, _ := rewarmID(r, nil, nil)
	if !ok {
		t.Fatal("thread was unidentified")
	}
	r.Header.Set("Authorization", "Bearer second")
	second, ok, _ := rewarmID(r, nil, nil)
	if !ok || first == second {
		t.Fatal("native credentials shared rewarm state")
	}

	cfg := rewarmConfig(time.Millisecond, 2)
	started, cancelled, others := make(chan struct{}), make(chan struct{}), make(chan struct{}, 2)
	old := m.begin(first, cfg, rewarmWindow{}, nil)
	old.finish(func(ctx context.Context) bool {
		close(started)
		<-ctx.Done()
		close(cancelled)
		return false
	})
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("expected an active prewarm")
	}
	m.begin(second, cfg, rewarmWindow{}, nil).finish(func(ctx context.Context) bool {
		others <- struct{}{}
		return false
	})
	m.begin(first, CacheRewarmConfig{}, rewarmWindow{}, nil)
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("new turn did not cancel an active ping")
	}
	select {
	case <-others:
	case <-time.After(time.Second):
		t.Fatal("other credential's ping was cancelled")
	}
	select {
	case <-others:
		t.Fatal("reported failure did not stop rewarming")
	case <-time.After(60 * time.Millisecond):
	}
}

type testRewarmTimer struct {
	delay   time.Duration
	run     func()
	stopped atomic.Bool
}

func (t *testRewarmTimer) Stop() bool { return !t.stopped.Swap(true) }

func recordRewarmTimers(m *rewarmManager) <-chan *testRewarmTimer {
	timers := make(chan *testRewarmTimer, 8)
	m.afterFunc = func(delay time.Duration, run func()) rewarmTimer {
		timer := &testRewarmTimer{delay: delay, run: run}
		timers <- timer
		return timer
	}
	return timers
}

func nextRewarmTimer(t *testing.T, timers <-chan *testRewarmTimer) *testRewarmTimer {
	t.Helper()
	select {
	case timer := <-timers:
		return timer
	case <-time.After(2 * time.Second):
		t.Fatal("missing rewarm timer")
		return nil
	}
}

func TestCacheRewarmClientActivityPostponesHTTPAndWebSocket(t *testing.T) {
	const interval = 26 * time.Millisecond
	for _, activity := range []string{"http", "websocket"} {
		t.Run(activity, func(t *testing.T) {
			pings := make(chan wsObject, 4)
			g, _, _ := setup(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					w.Header().Set("Content-Type", "text/event-stream")
					_, _ = io.WriteString(w, "data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"output_tokens\":1}}}\n\n")
					return
				}
				conn, err := websocket.Accept(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer conn.CloseNow()
				data, err := wsRead(r.Context(), conn)
				if err != nil {
					t.Error(err)
					return
				}
				var body wsObject
				if json.Unmarshal(data, &body) != nil {
					t.Error("invalid upstream test frame")
					return
				}
				if body["input"] != "client prewarm" {
					pings <- body
				}
				_ = wsWrite(r.Context(), conn, []byte(`{"type":"response.completed","response":{"id":"completed","output":[]}}`))
			}, nil, "")
			g.config.Native.CacheRewarm = rewarmConfig(interval, 2)
			timers := recordRewarmTimers(&g.rewarm)
			path := codexPath + "/responses"
			if w := request(t, g, http.MethodPost, path,
				`{"model":"gpt-test","input":"real prompt","client_metadata":{"thread_id":"thread"}}`); w.Code != 200 {
				t.Fatal(w.Code, w.Body.String())
			}
			old := nextRewarmTimer(t, timers)
			incoming := func() {
				t.Helper()
				if activity == "http" {
					w := request(t, g, http.MethodPost, path,
						`{"model":"gpt-test","input":"client prewarm","prompt_cache_options":{"prewarm":true},"client_metadata":{"thread_id":"thread"}}`)
					if w.Code != 200 {
						t.Fatal(w.Code, w.Body.String())
					}
				} else {
					conn := openWS(t, g)
					sendWS(t, conn, wsObject{"type": "response.create", "model": "gpt-test", "input": "client prewarm",
						"generate": false, "client_metadata": wsObject{"thread_id": "thread"}})
					if reply := terminalWS(t, conn); reply["type"] != "response.completed" {
						t.Fatal(reply)
					}
					_ = conn.CloseNow()
				}
			}
			// Deliver client activity just before the original deadline, then simulate an
			// already-dispatched callback from that deadline.
			incoming()
			postponed := nextRewarmTimer(t, timers)
			if !old.stopped.Load() || postponed.delay != interval {
				t.Fatal("client prewarm did not restart the full idle interval")
			}
			old.run()
			select {
			case ping := <-pings:
				t.Fatalf("previous idle deadline triggered a duplicate ping: %v", ping)
			default:
			}

			postponed.run()
			if ping := nextRewarm(t, pings); ping["input"] != "real prompt" {
				t.Fatal("client prewarm replaced the real prompt", ping)
			}
			old = nextRewarmTimer(t, timers)
			incoming()
			postponed = nextRewarmTimer(t, timers)
			old.run()
			postponed.run()
			if ping := nextRewarm(t, pings); ping["input"] != "real prompt" {
				t.Fatal("client prewarm replaced the real prompt", ping)
			}
			g.rewarm.mu.Lock()
			jobs := len(g.rewarm.jobs)
			attempts := g.rewarm.attempts
			g.rewarm.mu.Unlock()
			if jobs != 0 || attempts != 2 {
				t.Fatalf("prewarm changed ping budget: jobs=%d attempts=%d", jobs, attempts)
			}
		})
	}
}

func TestCacheRewarmClientActivityCancelsInFlightPing(t *testing.T) {
	m := new(rewarmManager)
	t.Cleanup(m.close)
	timers := recordRewarmTimers(m)
	key := [32]byte{1}
	ctx, stop := context.WithTimeout(context.Background(), 2*time.Second)
	defer stop()
	started, finished := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	m.begin(key, rewarmConfig(time.Millisecond, 2), rewarmWindow{}, nil).finish(func(ctx context.Context) bool {
		if calls.Add(1) == 1 {
			close(started)
			<-ctx.Done()
			return false
		}
		return true
	})
	first := nextRewarmTimer(t, timers)
	go func() {
		first.run()
		close(finished)
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("ping did not start")
	}
	m.touch(key, rewarmWindow{})
	select {
	case <-finished:
	case <-ctx.Done():
		t.Fatal("client activity did not cancel the stale ping")
	}
	nextRewarmTimer(t, timers).run()
	stats := map[string]int{}
	m.addStats(stats)
	if stats["cache_rewarm_attempts"] != 2 || stats["cache_rewarm_cancelled"] != 1 || stats["cache_rewarm_accepted"] != 1 || len(timers) != 0 {
		t.Fatalf("cancelled ping changed its budget: %v", stats)
	}
}

func TestCacheRewarmSkipsDisabledModelHistory(t *testing.T) {
	g, _, _ := setup(t, func(http.ResponseWriter, *http.Request) {}, nil, "")
	g.config.Native.ModelOverrides = []ModelOverride{{Pattern: "enabled-model", CacheRewarm: rewarmConfig(time.Hour, 1)}}
	req := httptest.NewRequest(http.MethodGet, codexPath+"/responses", nil)
	req.Header.Set("Authorization", "Bearer test")
	req.Header.Set("Thread-Id", "thread")
	s := rewarmSocket{gateway: g, request: req}
	s.create(map[string]json.RawMessage{"input": json.RawMessage(`["prompt"]`), "model": json.RawMessage(`"disabled-model"`)}, 100)
	if s.pending == nil || s.pending.payload != nil || len(s.pending.input) > 0 || s.prefix != nil {
		t.Fatal("retained a disabled model's prompt")
	}
	s.event([]byte(`{"type":"response.completed","response":{"id":"disabled","output":[]}}`))
	if s.pending != nil || len(s.history) > 0 || s.id != "" {
		t.Fatal("retained a disabled model's conversation")
	}
}
