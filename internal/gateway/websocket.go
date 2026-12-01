package gateway

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/coder/websocket"
)

type wsRoute struct {
	up     *upstream
	native bool
}

func (g *Gateway) websocketRoute(data []byte, headers http.Header) (wsRoute, []byte, map[string]json.RawMessage, error) {
	var payload map[string]json.RawMessage
	if json.Unmarshal(data, &payload) != nil || payload == nil {
		return wsRoute{}, nil, nil, errors.New("invalid WebSocket JSON object")
	}
	var kind, model string
	_ = json.Unmarshal(payload["type"], &kind)
	if kind != "response.create" {
		return wsRoute{}, nil, nil, errors.New("first WebSocket event must be response.create")
	}
	if json.Unmarshal(payload["model"], &model) != nil || model == "" {
		return wsRoute{}, nil, nil, errors.New("model is required")
	}
	prefix, modelID, hasPrefix := strings.Cut(model, "/")
	route := wsRoute{native: true}
	if hasPrefix && prefix != "chatgpt" {
		route = wsRoute{up: g.providers[prefix]}
		if route.up == nil || modelID == "" {
			return wsRoute{}, nil, nil, errors.New("unknown provider model prefix")
		}
	} else if g.config.ExternalOnly {
		return wsRoute{}, nil, nil, errors.New("use the native Codex route for OpenAI models")
	}
	if !hasPrefix {
		modelID = model
	}
	if modelID == "" {
		return wsRoute{}, nil, nil, errors.New("native model is required")
	}
	changed, err := g.applyModelDaybreak(payload, modelID, route.up, headers)
	if err != nil {
		return wsRoute{}, nil, nil, err
	}
	stripPrefix := hasPrefix && (route.native || route.up.config.Protocol == "responses")
	if stripPrefix {
		payload["model"], _ = json.Marshal(modelID)
	}
	if changed || stripPrefix {
		data, _ = json.Marshal(payload)
	}
	return route, data, payload, nil
}

func wsWrite(ctx context.Context, conn *websocket.Conn, data []byte) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	return conn.Write(ctx, websocket.MessageText, data)
}

func wsError(ctx context.Context, conn *websocket.Conn, status int, code, message string) {
	data, _ := json.Marshal(map[string]any{"type": "error", "status": status, "error": map[string]string{"type": "invalid_request_error", "code": code, "message": message}})
	_ = wsWrite(ctx, conn, data)
}

func wsRead(ctx context.Context, conn *websocket.Conn) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Hour)
	defer cancel()
	kind, data, err := conn.Read(ctx)
	if err == nil && kind != websocket.MessageText {
		err = errors.New("WebSocket events must be text")
	}
	return data, err
}

func requestsUpgrade(headers http.Header) bool {
	if len(headers.Values("Upgrade")) > 0 || len(headers.Values("Sec-WebSocket-Key")) > 0 ||
		len(headers.Values("Sec-WebSocket-Version")) > 0 {
		return true
	}
	for _, value := range headers.Values("Connection") {
		for token := range strings.SplitSeq(value, ",") {
			if strings.EqualFold(strings.TrimSpace(token), "upgrade") {
				return true
			}
		}
	}
	return false
}

const maxWebSocketSessions = 128

func (g *Gateway) serveWebSocket(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithCancel(r.Context())
	r = r.WithContext(ctx)
	defer cancel()
	g.wsMu.Lock()
	if g.closed || len(g.sockets) >= maxWebSocketSessions {
		g.wsMu.Unlock()
		writeError(w, http.StatusServiceUnavailable, "WebSocket admission unavailable")
		return
	}
	g.sockets[r] = cancel
	g.wsMu.Unlock()
	defer func() {
		g.wsMu.Lock()
		delete(g.sockets, r)
		g.wsMu.Unlock()
	}()

	var up *websocket.Conn
	opts := &websocket.AcceptOptions{CompressionMode: websocket.CompressionDisabled}
	if g.config.NativeOnly {
		hijacker := webSocketHijacker(w)
		if hijacker != nil {
			w = &nativeUpgradeWriter{ResponseWriter: w, hijacker: hijacker, open: func(w http.ResponseWriter) bool {
				up = g.openNativeWebSocket(w, r)
				return up != nil
			}}
		}
	}
	conn, err := websocket.Accept(w, r, opts)
	if up != nil {
		defer up.CloseNow()
	}
	if err != nil {
		return
	}
	defer conn.CloseNow()
	conn.SetReadLimit(requestLimit)
	first, err := wsRead(r.Context(), conn)
	if err != nil {
		return
	}
	route, first, payload, err := g.websocketRoute(first, r.Header)
	if err != nil {
		wsError(r.Context(), conn, 400, "invalid_request", err.Error())
		return
	}
	if route.up != nil && route.up.websocket != nil {
		route.up.websocket(r.Context(), conn, first, g.recordWebSocketCreate)
		return
	}
	g.recordWebSocketCreate(string(payload["generate"]) == "false")
	g.relayWebSocket(r, conn, up, route, first, payload)
}

func (g *Gateway) recordWebSocketCreate(generateFalse bool) {
	g.wsMu.Lock()
	defer g.wsMu.Unlock()
	g.wsCreates++
	if generateFalse {
		g.wsGenerateFalse++
	}
}

// Accept writes 101 only after validating the downstream handshake.
type nativeUpgradeWriter struct {
	http.ResponseWriter
	hijacker http.Hijacker
	open     func(http.ResponseWriter) bool
	failed   bool
}

func (w *nativeUpgradeWriter) WriteHeader(status int) {
	if status == http.StatusSwitchingProtocols {
		w.failed = !w.open(w.ResponseWriter)
	}
	if !w.failed {
		w.ResponseWriter.WriteHeader(status)
	}
}

func (w *nativeUpgradeWriter) Write(body []byte) (int, error) {
	if w.failed {
		return len(body), nil
	}
	return w.ResponseWriter.Write(body)
}

func (w *nativeUpgradeWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	if w.failed {
		return nil, nil, errors.New("upstream WebSocket handshake failed")
	}
	return w.hijacker.Hijack()
}

func webSocketHijacker(w http.ResponseWriter) http.Hijacker {
	for {
		switch v := w.(type) {
		case http.Hijacker:
			return v
		case interface{ Unwrap() http.ResponseWriter }:
			w = v.Unwrap()
		default:
			return nil
		}
	}
}

func (g *Gateway) openNativeWebSocket(w http.ResponseWriter, r *http.Request) *websocket.Conn {
	up, response, err := g.dialWebSocket(r, wsRoute{native: true})
	if response != nil {
		for name := range response.Header {
			if strings.HasPrefix(strings.ToLower(name), "sec-websocket-") {
				response.Header.Del(name)
			}
		}
	}
	if err == nil {
		copyHeaders(w.Header(), response.Header)
		return up
	}
	w.Header().Del("Upgrade")
	w.Header().Del("Connection")
	w.Header().Del("Sec-WebSocket-Accept")
	if response != nil && response.Body != nil {
		defer response.Body.Close()
	}
	if response != nil && response.StatusCode >= 400 && response.StatusCode <= 599 {
		copyHeaders(w.Header(), response.Header)
		w.Header().Del("Content-Length")
		w.Header().Del("Content-Encoding")
		w.WriteHeader(response.StatusCode)
		if response.Body != nil {
			_, _ = io.Copy(w, response.Body)
		}
		return nil
	}
	writeError(w, http.StatusBadGateway, "upstream WebSocket connection failed")
	return nil
}

func upstreamWebSocketHeaders(in http.Header, up *upstream) http.Header {
	headers := in.Clone()
	headers.Del("X-Litellm-Api-Key")
	if up != nil {
		headers = providerHeaders(in, up.key)
		if beta := in.Get("OpenAI-Beta"); beta != "" {
			headers.Set("OpenAI-Beta", beta)
		}
	}
	for _, value := range headers.Values("Connection") {
		for _, name := range strings.Split(value, ",") {
			headers.Del(strings.TrimSpace(name))
		}
	}
	for name := range headers {
		if strings.HasPrefix(strings.ToLower(name), "sec-websocket-") {
			headers.Del(name)
		}
	}
	for _, name := range []string{"Connection", "Upgrade", "Proxy-Authorization", "Proxy-Connection", "Keep-Alive", "TE", "Trailer", "Transfer-Encoding", "Host"} {
		headers.Del(name)
	}
	return headers
}

func responsesURL(base *url.URL, query string) url.URL {
	target := *base
	target.Path = strings.TrimRight(base.Path, "/") + "/responses"
	target.RawPath = ""
	target.RawQuery = query
	return target
}

func websocketScheme(scheme string) string {
	if scheme == "https" {
		return "wss"
	}
	return "ws"
}

func (g *Gateway) dialWebSocket(r *http.Request, route wsRoute) (*websocket.Conn, *http.Response, error) {
	base, _ := parseBase(g.config.Native.BaseURL)
	if route.up != nil {
		base = route.up.base
	}
	headers := upstreamWebSocketHeaders(r.Header, route.up)
	if g.config.NativeOnly {
		headers.Set("Accept-Encoding", "identity")
	}
	target := responsesURL(base, r.URL.RawQuery)
	target.Scheme = websocketScheme(target.Scheme)
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
	defer cancel()
	return websocket.Dial(ctx, target.String(), &websocket.DialOptions{HTTPClient: g.client, HTTPHeader: headers, CompressionMode: websocket.CompressionDisabled})
}

func (g *Gateway) relayWebSocket(r *http.Request, downstream, up *websocket.Conn, route wsRoute, first []byte, payload map[string]json.RawMessage) {
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	if up == nil {
		var response *http.Response
		var err error
		up, response, err = g.dialWebSocket(r, route)
		if err != nil {
			status := http.StatusBadGateway
			if response != nil {
				if response.StatusCode >= 400 && response.StatusCode <= 599 {
					status = response.StatusCode
				}
				if response.Body != nil {
					_ = response.Body.Close()
				}
			}
			wsError(ctx, downstream, status, "upstream_error", "upstream WebSocket connection failed")
			return
		}
	}
	defer up.CloseNow()
	up.SetReadLimit(requestLimit)
	var rewarm *rewarmSocket
	if g.rewarmEnabled(route.up) {
		rewarm = &rewarmSocket{gateway: g, request: r, up: route.up}
		defer rewarm.close()
	}
	rewarm.create(payload, len(first))
	if wsWrite(ctx, up, first) != nil {
		return
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer cancel()
		for {
			data, err := wsRead(ctx, up)
			if err != nil {
				code := websocket.CloseStatus(err)
				switch {
				case code >= websocket.StatusNormalClosure && code <= websocket.StatusUnsupportedData,
					code >= websocket.StatusInvalidFramePayloadData && code <= websocket.StatusBadGateway,
					code >= 3000 && code <= 4999:
					_ = downstream.Close(code, "upstream WebSocket closed")
				}
				return
			}
			rewarm.event(data)
			if wsWrite(ctx, downstream, data) != nil {
				return
			}
		}
	}()
	defer func() { cancel(); _ = up.CloseNow(); _ = downstream.CloseNow(); <-done }()
	for {
		data, err := wsRead(ctx, downstream)
		if err != nil {
			return
		}
		var event struct {
			Type string `json:"type"`
		}
		if json.Unmarshal(data, &event) != nil {
			wsError(ctx, downstream, 400, "invalid_request", "invalid WebSocket JSON object")
			continue
		}
		if event.Type == "response.create" {
			selected, rewritten, payload, err := g.websocketRoute(data, r.Header)
			if err != nil {
				wsError(ctx, downstream, 400, "invalid_request", err.Error())
				continue
			}
			if selected != route {
				wsError(ctx, downstream, 400, "invalid_request", "WebSocket connection cannot change upstream; open another connection")
				continue
			}
			g.recordWebSocketCreate(string(payload["generate"]) == "false")
			rewarm.create(payload, len(rewritten))
			data = rewritten
		}
		if wsWrite(ctx, up, data) != nil {
			return
		}
	}
}

// Close releases conversation history and cancels admitted WebSocket sessions.
func (g *Gateway) Close() error {
	g.wsMu.Lock()
	g.closed = true
	g.rewarm.close()
	for _, cancel := range g.sockets {
		cancel()
	}
	clear(g.sockets)
	g.wsMu.Unlock()
	g.history.Close()
	return nil
}
