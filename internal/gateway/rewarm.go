package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
)

const (
	rewarmBodyLimit = 8 << 20
	rewarmSlots     = 16
	rewarmTimeout   = 30 * time.Second
)

type rewarmManager struct {
	mu             sync.Mutex
	jobs           map[[32]byte]*rewarmJob
	histories      map[*rewarmHistory]struct{}
	compactions    [2 * rewarmSlots]rewarmCompaction
	nextCompaction int
	afterFunc      func(time.Duration, func()) rewarmTimer
	attempts       int
	accepted       int
	failed         int
	cancelled      int
	closed         bool
}

type rewarmJob struct {
	owner     *rewarmManager
	key       [32]byte
	window    rewarmWindow
	interval  time.Duration
	remaining int
	ping      func(context.Context) bool
	call      *rewarmCall
}

type rewarmTimer interface{ Stop() bool }

type rewarmCall struct {
	timer  rewarmTimer
	cancel context.CancelFunc
}

func (m *rewarmManager) begin(key [32]byte, cfg CacheRewarmConfig, window rewarmWindow, history *rewarmHistory) *rewarmJob {
	m.mu.Lock()
	defer m.mu.Unlock()
	if history != nil && history.stale.Load() {
		return nil
	}
	if m.windowBlocked(key, window) {
		if history != nil {
			history.stale.Store(true)
		}
		return nil
	}
	if old := m.jobs[key]; old != nil {
		if window.Number != nil && old.window.Number != nil && *window.Number < *old.window.Number {
			if history != nil {
				history.stale.Store(true)
			}
			return nil
		}
		old.remove()
	}
	if history != nil {
		history.window = window
	}
	if m.closed || !cfg.enabled() || len(m.jobs) >= rewarmSlots {
		return nil
	}
	if m.jobs == nil {
		m.jobs = make(map[[32]byte]*rewarmJob)
	}
	job := &rewarmJob{owner: m, key: key, window: window, interval: *cfg.Interval, remaining: *cfg.MaxPings}
	m.jobs[key] = job
	return job
}

func (m *rewarmManager) touch(key [32]byte, window rewarmWindow) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if job := m.jobs[key]; job != nil && job.ping != nil && !m.windowBlocked(key, window) {
		job.schedule()
	}
}

// stop, remove and schedule require the manager mutex.
func (j *rewarmJob) stop() {
	if j.call == nil {
		return
	}
	j.call.timer.Stop()
	if j.call.cancel != nil {
		j.call.cancel()
	}
	j.call = nil
}

func (j *rewarmJob) remove() {
	j.stop()
	delete(j.owner.jobs, j.key)
}

func (j *rewarmJob) schedule() {
	j.stop()
	if j.remaining == 0 {
		j.remove()
		return
	}
	call := new(rewarmCall)
	j.call = call
	run := func() { j.run(call) }
	if j.owner.afterFunc != nil {
		call.timer = j.owner.afterFunc(j.interval, run)
	} else {
		call.timer = time.AfterFunc(j.interval, run)
	}
}

func (j *rewarmJob) finish(ping func(context.Context) bool) {
	if j == nil {
		return
	}
	j.owner.mu.Lock()
	defer j.owner.mu.Unlock()
	if j.owner.jobs[j.key] != j {
		return
	}
	if ping == nil {
		j.remove()
		return
	}
	j.ping = ping
	j.schedule()
}

func (j *rewarmJob) run(call *rewarmCall) {
	m := j.owner
	m.mu.Lock()
	if j.call != call {
		m.mu.Unlock()
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), rewarmTimeout)
	call.cancel = cancel
	j.remaining--
	m.attempts++
	ping := j.ping
	m.mu.Unlock()

	ok := ctx.Err() == nil && ping(ctx)
	cancel()
	m.mu.Lock()
	defer m.mu.Unlock()
	current := j.call == call
	switch {
	case ok:
		m.accepted++
	case !current:
		m.cancelled++
	default:
		m.failed++
	}
	if current {
		if ok {
			j.schedule()
		} else {
			j.remove()
		}
	}
}

func (m *rewarmManager) reserveHistory(key [32]byte, window rewarmWindow) *rewarmHistory {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed || len(m.histories) >= rewarmSlots || m.windowBlocked(key, window) {
		return nil
	}
	if m.histories == nil {
		m.histories = make(map[*rewarmHistory]struct{})
	}
	history := &rewarmHistory{key: key, window: window}
	m.histories[history] = struct{}{}
	return history
}

func (m *rewarmManager) releaseHistory(history *rewarmHistory) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.histories, history)
}

func (m *rewarmManager) addStats(stats map[string]int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	stats["cache_rewarm_attempts"] = m.attempts
	stats["cache_rewarm_accepted"] = m.accepted
	stats["cache_rewarm_failed"] = m.failed
	stats["cache_rewarm_cancelled"] = m.cancelled
}

func (m *rewarmManager) close() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
	for _, job := range m.jobs {
		job.remove()
	}
}

func rewarmID(r *http.Request, up *upstream, payload map[string]json.RawMessage) ([32]byte, bool, rewarmActivity) {
	var metadata struct {
		ThreadID  string `json:"thread_id"`
		SessionID string `json:"session_id"`
		Turn      string `json:"x-codex-turn-metadata"`
	}
	_ = json.Unmarshal(payload["client_metadata"], &metadata)
	if metadata.Turn == "" && r.Method == http.MethodPost {
		metadata.Turn = r.Header.Get("X-Codex-Turn-Metadata")
	}
	var activity rewarmActivity
	_ = json.Unmarshal([]byte(metadata.Turn), &activity)
	if len(activity.ContextID) > 256 {
		activity.ContextID = ""
	}
	thread := metadata.ThreadID
	if thread == "" {
		thread = activity.ThreadID
	}
	if thread == "" {
		thread = r.Header.Get("Thread-Id")
	}
	if thread == "" {
		thread = metadata.SessionID
	}
	if thread == "" {
		thread = activity.SessionID
	}
	if thread == "" {
		thread = r.Header.Get("Session-Id")
	}
	if thread == "" || len(thread) > 256 {
		return [32]byte{}, false, activity
	}

	provider := "chatgpt"
	auth := r.Header.Get("Authorization")
	cookie := ""
	if up != nil {
		provider = up.config.Prefix
	} else if auth == "" {
		cookie = r.Header.Get("Cookie")
		if cookie == "" {
			return [32]byte{}, false, activity
		}
	}
	scope, _ := json.Marshal([]any{provider, thread, auth, cookie, r.Header.Values("ChatGPT-Account-ID"),
		r.Header.Values("OpenAI-Organization"), r.Header.Values("OpenAI-Project")})
	return sha256.Sum256(scope), true, activity
}

func (g *Gateway) rewarmPolicy(up *upstream) (CacheRewarmConfig, []ModelOverride) {
	if up == nil {
		return g.config.Native.CacheRewarm, g.config.Native.ModelOverrides
	}
	return up.config.CacheRewarm, up.config.ModelOverrides
}

func (g *Gateway) rewarmEnabled(up *upstream) bool {
	policy, overrides := g.rewarmPolicy(up)
	if policy.enabled() {
		return true
	}
	for _, override := range overrides {
		if policy.with(override.CacheRewarm).enabled() {
			return true
		}
	}
	return false
}

func (g *Gateway) modelRewarm(up *upstream, model string) CacheRewarmConfig {
	policy, overrides := g.rewarmPolicy(up)
	return policy.forModel(overrides, model)
}

func rewarmOptions(payload map[string]json.RawMessage) (map[string]json.RawMessage, bool) {
	options := make(map[string]json.RawMessage)
	if value := payload["prompt_cache_options"]; len(value) > 0 && string(value) != "null" {
		if json.Unmarshal(value, &options) != nil {
			return nil, false
		}
	}
	return options, true
}

func isPrewarm(payload map[string]json.RawMessage) bool {
	options, _ := rewarmOptions(payload)
	return string(payload["generate"]) == "false" || string(options["prewarm"]) == "true"
}

func hasJSONValue(value json.RawMessage) bool {
	return len(value) != 0 && string(value) != "null"
}

func prewarmBody(payload map[string]json.RawMessage, native bool) []byte {
	options, ok := rewarmOptions(payload)
	if !ok || string(options["mode"]) == `"explicit"` || !hasJSONValue(payload["input"]) || hasJSONValue(payload["previous_response_id"]) ||
		hasJSONValue(payload["conversation"]) || string(payload["background"]) == "true" {
		return nil
	}
	payload["store"] = json.RawMessage("false")
	delete(payload, "background")
	if native {
		payload["type"] = json.RawMessage(`"response.create"`)
		payload["generate"] = json.RawMessage("false")
		payload["stream"] = json.RawMessage("true")
	} else {
		options["prewarm"] = json.RawMessage("true")
		delete(options, "comparison_response_id")
		payload["prompt_cache_options"], _ = json.Marshal(options)
		delete(payload, "type")
		delete(payload, "generate")
		delete(payload, "stream_options")
		payload["stream"] = json.RawMessage("false")
	}
	body, err := json.Marshal(payload)
	if err != nil || len(body) > rewarmBodyLimit {
		return nil
	}
	return body
}

func (g *Gateway) rewarmPing(r *http.Request, up *upstream, payload map[string]json.RawMessage) func(context.Context) bool {
	body := prewarmBody(payload, up == nil)
	if body == nil {
		return nil
	}
	base, _ := parseBase(g.config.Native.BaseURL)
	if up != nil {
		base = up.base
	}
	target := responsesURL(base, r.URL.RawQuery)
	if up == nil {
		target.Scheme = websocketScheme(target.Scheme)
		headers := upstreamWebSocketHeaders(r.Header, nil)
		headers.Del("Content-Length")
		headers.Del("Content-Encoding")
		if headers.Get("OpenAI-Beta") == "" {
			headers.Set("OpenAI-Beta", "responses_websockets=2026-02-06")
		}
		return func(ctx context.Context) bool { return g.rewarmWebSocket(ctx, target, headers, body) }
	}
	headers := providerHeaders(r.Header, up.key)
	headers.Set("Content-Type", "application/json")
	headers.Set("Accept", "application/json")
	return func(ctx context.Context) bool {
		return g.rewarmHTTP(ctx, target, headers, body)
	}
}

func (g *Gateway) rewarmHTTP(ctx context.Context, target url.URL, headers http.Header, body []byte) bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), bytes.NewReader(body))
	if err != nil {
		return false
	}
	req.Header = headers.Clone()
	resp, err := g.client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return false
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, rewarmBodyLimit+1))
	var result struct {
		Status string            `json:"status"`
		Output []json.RawMessage `json:"output"`
	}
	return err == nil && len(data) <= rewarmBodyLimit && json.Unmarshal(data, &result) == nil &&
		result.Status == "completed" && result.Output != nil && len(result.Output) == 0
}

func (g *Gateway) rewarmWebSocket(ctx context.Context, target url.URL, headers http.Header, body []byte) bool {
	conn, response, err := websocket.Dial(ctx, target.String(), &websocket.DialOptions{
		HTTPClient: g.client, HTTPHeader: headers, CompressionMode: websocket.CompressionDisabled,
	})
	if err != nil {
		if response != nil && response.Body != nil {
			_ = response.Body.Close()
		}
		return false
	}
	defer conn.CloseNow()
	conn.SetReadLimit(rewarmBodyLimit)
	if wsWrite(ctx, conn, body) != nil {
		return false
	}
	for {
		data, err := wsRead(ctx, conn)
		if err != nil {
			return false
		}
		var event struct {
			Type     string `json:"type"`
			Response struct {
				Output []json.RawMessage `json:"output"`
			} `json:"response"`
		}
		if json.Unmarshal(data, &event) != nil {
			return false
		}
		switch {
		case event.Type == "response.completed":
			return event.Response.Output != nil && len(event.Response.Output) == 0
		case event.Type == "error", event.Type == "response.failed", event.Type == "response.incomplete",
			strings.HasPrefix(event.Type, "response.output_"):
			return false
		}
	}
}
