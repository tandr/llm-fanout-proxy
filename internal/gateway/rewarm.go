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
	mu        sync.Mutex
	jobs      map[[32]byte]*rewarmJob
	history   int
	attempts  int
	accepted  int
	failed    int
	cancelled int
	closed    bool
}

type rewarmJob struct {
	owner     *rewarmManager
	key       [32]byte
	ctx       context.Context
	cancel    context.CancelFunc
	timer     *time.Timer
	interval  time.Duration
	remaining int
}

func (m *rewarmManager) begin(key [32]byte, cfg CacheRewarmConfig) *rewarmJob {
	m.mu.Lock()
	defer m.mu.Unlock()
	if old := m.jobs[key]; old != nil {
		old.remove()
	}
	if m.closed || !cfg.enabled() || len(m.jobs) >= rewarmSlots {
		return nil
	}
	if m.jobs == nil {
		m.jobs = make(map[[32]byte]*rewarmJob)
	}
	ctx, cancel := context.WithCancel(context.Background())
	job := &rewarmJob{owner: m, key: key, ctx: ctx, cancel: cancel, interval: *cfg.Interval, remaining: *cfg.MaxPings}
	m.jobs[key] = job
	return job
}

// remove is called with the manager mutex held.
func (j *rewarmJob) remove() {
	if j.owner.jobs[j.key] != j {
		return
	}
	if j.timer != nil {
		j.timer.Stop()
	}
	j.cancel()
	delete(j.owner.jobs, j.key)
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
	if ping == nil || j.remaining == 0 {
		j.remove()
		return
	}
	j.timer = time.AfterFunc(j.interval, func() {
		j.owner.mu.Lock()
		if j.owner.jobs[j.key] != j {
			j.owner.mu.Unlock()
			return
		}
		j.remaining--
		j.owner.attempts++
		j.owner.mu.Unlock()

		ctx, cancel := context.WithTimeout(j.ctx, rewarmTimeout)
		ok := ctx.Err() == nil && ping(ctx)
		cancel()
		j.owner.mu.Lock()
		switch {
		case ok:
			j.owner.accepted++
		case j.ctx.Err() != nil:
			j.owner.cancelled++
		default:
			j.owner.failed++
		}
		j.owner.mu.Unlock()
		if ok {
			j.finish(ping)
		} else {
			j.finish(nil)
		}
	})
}

func (m *rewarmManager) reserveHistory() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed || m.history >= rewarmSlots {
		return false
	}
	m.history++
	return true
}

func (m *rewarmManager) releaseHistory() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.history--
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

func rewarmID(r *http.Request, up *upstream, payload map[string]json.RawMessage) ([32]byte, bool) {
	var metadata struct {
		ThreadID  string `json:"thread_id"`
		SessionID string `json:"session_id"`
	}
	_ = json.Unmarshal(payload["client_metadata"], &metadata)
	thread := metadata.ThreadID
	if thread == "" {
		thread = r.Header.Get("Thread-Id")
	}
	if thread == "" {
		thread = metadata.SessionID
	}
	if thread == "" {
		thread = r.Header.Get("Session-Id")
	}
	if thread == "" || len(thread) > 256 {
		return [32]byte{}, false
	}

	provider := "chatgpt"
	auth := r.Header.Get("Authorization")
	cookie := ""
	if up != nil {
		provider = up.config.Prefix
	} else if auth == "" {
		cookie = r.Header.Get("Cookie")
		if cookie == "" {
			return [32]byte{}, false
		}
	}
	scope, _ := json.Marshal([]any{provider, thread, auth, cookie, r.Header.Values("ChatGPT-Account-ID"),
		r.Header.Values("OpenAI-Organization"), r.Header.Values("OpenAI-Project")})
	return sha256.Sum256(scope), true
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

func (g *Gateway) startRewarm(up *upstream, key [32]byte, payload map[string]json.RawMessage) *rewarmJob {
	var model string
	_ = json.Unmarshal(payload["model"], &model)
	policy, overrides := g.rewarmPolicy(up)
	return g.rewarm.begin(key, policy.forModel(overrides, model))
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
