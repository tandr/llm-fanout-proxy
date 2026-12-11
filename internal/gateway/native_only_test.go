package gateway

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestNativeOnlyIsolationAndLoginRecovery(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "native.yaml")
	if err := os.WriteFile(configPath, []byte(`native:
  model_overrides:
    - pattern: gpt-test
      daybreak: true
providers:
  - prefix: external
    base_url: https://unused.test
    protocol: responses
    api_key_env: UNSET_NATIVE_TEST_PROVIDER_KEY
`), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadNative(configPath)
	if err != nil {
		t.Fatal(err)
	}
	untrusted := cfg
	untrusted.Native.BaseURL = "https://untrusted.test/backend-api/codex"
	if _, err := New(untrusted); err == nil {
		t.Fatal("native-only accepted a different upstream")
	}
	g, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	backend := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != "chatgpt.com" || r.Header.Get("ChatGPT-Account-Id") != "account" ||
			r.Header.Get("X-Litellm-Api-Key") != "" {
			t.Error("wrong native upstream or authorization headers")
		}
		w.Header().Set("X-OpenAI-Entitlement", "test")
		switch r.Header.Get("Authorization") {
		case "Bearer expired":
			http.Error(w, "refresh required", http.StatusUnauthorized)
			return
		case "Bearer native-secret":
		default:
			t.Error("unexpected upstream caller")
		}
		if r.URL.Path == codexPath+"/models" {
			_, _ = io.WriteString(w, `{"models":[{"slug":"gpt-test","available_access_programs":{"cyber":["daybreak_red"]}}]}`)
			return
		}
		if r.Header.Get("Upgrade") == "" {
			if body, _ := io.ReadAll(r.Body); string(body) != `{"access_programs":{"cyber":"daybreak_red"},"model":"gpt-test"}` {
				t.Errorf("native HTTP model policy was skipped: %s", body)
			}
			_, _ = io.WriteString(w, "data: native\n\n")
			return
		}
		w.Header().Set("X-Codex-Turn-State", "native-state")
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer c.CloseNow()
		if event, err := wsRead(r.Context(), c); err != nil ||
			string(event) != `{"access_programs":{"cyber":"daybreak_red"},"model":"gpt-test","type":"response.create"}` {
			t.Errorf("expected a routed response.create event, got %s %v", event, err)
			return
		}
		_ = wsWrite(r.Context(), c, []byte(`{"type":"response.completed"}`))
		_, _ = wsRead(r.Context(), c)
	}))
	defer backend.Close()
	transport := backend.Client().Transport.(*http.Transport).Clone()
	transport.TLSClientConfig.ServerName = "example.com"
	transport.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", backend.Listener.Addr().String())
	}
	g.client.Transport = transport
	g.native.Transport = transport
	defer transport.CloseIdleConnections()

	unauthenticated := httptest.NewRequest(http.MethodGet, codexPath+"/models", nil)
	unauthenticated.Header.Set("X-Litellm-Api-Key", "gateway-secret")
	w := httptest.NewRecorder()
	g.ServeHTTP(w, unauthenticated)
	if w.Code != 401 {
		t.Fatal("gateway key alone authorized native request", w.Code)
	}
	unauthenticated.Header.Set("Authorization", "Bearer native-secret")
	w = httptest.NewRecorder()
	g.ServeHTTP(w, unauthenticated)
	if w.Code != 401 {
		t.Fatal("bearer without account authorized native request", w.Code)
	}
	unauthenticated.Header.Set("ChatGPT-Account-Id", "account")
	unauthenticated.Header.Set("X-OpenAI-Internal-Codex-Residency", "us")
	w = httptest.NewRecorder()
	g.ServeHTTP(w, unauthenticated)
	if w.Code != 403 {
		t.Fatal("managed residency reached the default route", w.Code)
	}
	if w := request(t, g, http.MethodGet, codexPath+"/models", ""); w.Code != 200 ||
		!strings.Contains(w.Body.String(), "gpt-test") || !strings.Contains(w.Body.String(), `"available_access_programs":{"cyber":["daybreak_red"]}`) ||
		w.Header().Get("X-OpenAI-Entitlement") != "test" {
		t.Fatal(w.Code, w.Body)
	}
	if w := request(t, g, http.MethodPost, codexPath+"/responses", `{"model":"gpt-test"}`); w.Code != 200 ||
		w.Body.String() != "data: native\n\n" {
		t.Fatal(w.Code, w.Body)
	}
	if w := request(t, g, http.MethodPost, codexPath+"/responses", `{"model":"external/example"}`); w.Code != 400 {
		t.Fatal("external model entered native-only route", w.Code)
	}
	if w := request(t, g, http.MethodGet, codexPath+"/%2e%2e/other", ""); w.Code != 404 {
		t.Fatal("accepted noncanonical Codex path", w.Code)
	}

	server := httptest.NewServer(g)
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	address := "ws" + strings.TrimPrefix(server.URL, "http") + codexPath + "/responses"
	headers := http.Header{}
	headers.Set("Authorization", "Bearer expired")
	headers.Set("ChatGPT-Account-Id", "account")
	_, response, err := websocket.Dial(ctx, address, &websocket.DialOptions{HTTPHeader: headers})
	if err == nil || response == nil || response.StatusCode != 401 || response.Header.Get("X-OpenAI-Entitlement") != "test" {
		t.Fatalf("upstream login failure was hidden: err=%v response=%v", err, response)
	}
	_ = response.Body.Close()
	headers.Set("Authorization", "Bearer native-secret")
	c, response, err := websocket.Dial(ctx, address, &websocket.DialOptions{HTTPHeader: headers})
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseNow()
	if response.Header.Get("X-Codex-Turn-State") != "native-state" {
		t.Fatal("missing native turn state")
	}
	sendWS(t, c, wsObject{"type": "response.create", "model": "chatgpt/gpt-test"})
	if reply := nextWS(t, c); reply["type"] != "response.completed" {
		t.Fatal(reply)
	}
	sendWS(t, c, wsObject{"type": "response.create", "model": "external/example"})
	if reply := nextWS(t, c); reply["type"] != "error" {
		t.Fatal("WebSocket switched to another provider", reply)
	}
}
