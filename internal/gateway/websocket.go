package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"io"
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

func (g *Gateway) serveWebSocket(w http.ResponseWriter, r *http.Request) {
	var up *websocket.Conn
	if g.config.NativeOnly {
		var response *http.Response
		var err error
		up, response, err = g.dialWebSocket(r, wsRoute{native: true})
		if err != nil {
			if response != nil && response.StatusCode >= 400 && response.StatusCode <= 599 {
				copyHeaders(w.Header(), response.Header)
				w.Header().Del("Content-Length")
				w.Header().Del("Content-Encoding")
				w.WriteHeader(response.StatusCode)
				if response.Body != nil {
					defer response.Body.Close()
					_, _ = io.Copy(w, response.Body)
				}
				return
			}
			writeError(w, http.StatusBadGateway, "upstream WebSocket connection failed")
			return
		}
		defer up.CloseNow()
		copyHeaders(w.Header(), response.Header)
		for name := range w.Header() {
			if strings.HasPrefix(strings.ToLower(name), "sec-websocket-") {
				w.Header().Del(name)
			}
		}
	}
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{CompressionMode: websocket.CompressionDisabled})
	if err != nil {
		return
	}
	conn.SetReadLimit(requestLimit)
	g.wsMu.Lock()
	if g.closed || len(g.sockets) >= 128 {
		g.wsMu.Unlock()
		_ = conn.CloseNow()
		return
	}
	g.sockets[conn] = struct{}{}
	g.wsMu.Unlock()
	defer func() { _ = conn.CloseNow(); g.wsMu.Lock(); delete(g.sockets, conn); g.wsMu.Unlock() }()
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
		route.up.websocket(r.Context(), conn, first)
		return
	}
	g.relayWebSocket(r, conn, up, route, first, payload)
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
		rewarm = &rewarmSocket{gateway: g, request: r, up: route.up, reserved: g.rewarm.reserveHistory()}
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
			rewarm.create(payload, len(rewritten))
			data = rewritten
		}
		if wsWrite(ctx, up, data) != nil {
			return
		}
	}
}

// Close releases conversation history and closes hijacked WebSocket connections.
func (g *Gateway) Close() error {
	g.wsMu.Lock()
	g.closed = true
	connections := make([]*websocket.Conn, 0, len(g.sockets))
	for conn := range g.sockets {
		connections = append(connections, conn)
	}
	g.wsMu.Unlock()
	for _, conn := range connections {
		_ = conn.CloseNow()
	}
	g.rewarm.close()
	g.history.Close()
	return nil
}
