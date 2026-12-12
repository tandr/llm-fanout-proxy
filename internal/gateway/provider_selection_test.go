package gateway

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/coder/websocket"
)

func TestProviderSelectionRoutes(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/lithos/") && r.Header.Get("Authorization") != "Bearer lithos-secret" {
			t.Error("Lithos was contacted without its configured credential")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case codexPath + "/models":
			_, _ = io.WriteString(w, `{"models":[{"slug":"gpt-test"}]}`)
			return
		case "/lithos/models", "/other/models":
			_, _ = io.WriteString(w, `{"data":[{"id":"model"}]}`)
			return
		}
		if r.Header.Get("Upgrade") != "websocket" {
			_, _ = io.Copy(w, r.Body)
			return
		}
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.CloseNow()
		for {
			kind, data, err := conn.Read(r.Context())
			if err != nil || conn.Write(r.Context(), kind, data) != nil {
				return
			}
		}
	}))
	defer backend.Close()

	path := filepath.Join(t.TempDir(), "fanout.yaml")
	config := fmt.Sprintf(`api_key_env: TEST_GATEWAY_KEY
native:
  base_url: %[1]s/backend-api/codex
providers:
  - prefix: lithos
    base_url: %[1]s/lithos
    protocol: responses
    api_key_env: TEST_LITHOS_KEY
  - prefix: other
    base_url: %[1]s/other
    protocol: responses
    api_key_env: TEST_OTHER_KEY
`, backend.URL)
	if err := os.WriteFile(path, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name, args, unavailable string
		models                  []string
	}{
		{"default", "", "", []string{"gpt-test", "lithos/model", "other/model"}},
		{"native with gateway auth", "openai", "", []string{"gpt-test"}},
		{"external only", "lithos", "", []string{"lithos/model"}},
		{"mixed", "lithos,openai", "", []string{"gpt-test", "lithos/model"}},
		{"missing credential", "openai,lithos,other", "lithos", []string{"gpt-test", "other/model"}},
		{"only credential missing", "lithos", "lithos", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("TEST_GATEWAY_KEY", "gateway-secret")
			for prefix, env := range map[string]string{"lithos": "TEST_LITHOS_KEY", "other": "TEST_OTHER_KEY"} {
				value := ""
				if slices.Contains(tc.models, prefix+"/model") {
					value = prefix + "-secret"
				}
				t.Setenv(env, value)
			}
			cfg, err := Load(path)
			if err != nil {
				t.Fatal(err)
			}
			if tc.args != "" {
				if err := cfg.SelectProviders(tc.args); err != nil {
					t.Fatal(err)
				}
			}
			g, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer g.Close()
			checkErr := g.CheckProviderKeys()
			if tc.unavailable == "" && checkErr != nil ||
				tc.unavailable != "" && (checkErr == nil || !strings.Contains(checkErr.Error(), "TEST_LITHOS_KEY")) {
				t.Fatalf("strict credential check returned %v", checkErr)
			}

			if tc.args == "openai" {
				r := httptest.NewRequest(http.MethodGet, codexPath+"/models", nil)
				r.Header.Set("Authorization", "Bearer native-secret")
				r.Header.Set("ChatGPT-Account-Id", "account")
				w := httptest.NewRecorder()
				g.ServeHTTP(w, r)
				if w.Code != http.StatusUnauthorized {
					t.Fatalf("native selection accepted a request without the gateway key: %d", w.Code)
				}
				w = request(t, g, http.MethodPost, codexPath+"/responses/compact", `{"model":"lithos/model"}`)
				if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "native compaction") {
					t.Fatalf("unselected model reached native compaction: %d %s", w.Code, w.Body)
				}
				native := `{"model":"chatgpt/gpt-test"}`
				w = request(t, g, http.MethodPost, codexPath+"/responses/compact", native)
				if w.Code != http.StatusOK || w.Body.String() != native {
					t.Fatalf("native compaction %d %s", w.Code, w.Body)
				}
			}
			w := request(t, g, http.MethodGet, codexPath+"/models", "")
			var catalog struct {
				Models []struct{ Slug string }
			}
			if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &catalog) != nil || catalog.Models == nil {
				t.Fatalf("catalog %d %s", w.Code, w.Body)
			}
			var slugs []string
			for _, model := range catalog.Models {
				slugs = append(slugs, model.Slug)
			}
			if !slices.Equal(slugs, tc.models) {
				t.Fatalf("catalog slugs %v, want %v", slugs, tc.models)
			}

			for _, model := range []string{"chatgpt/gpt-test", "lithos/model", "other/model"} {
				prefix, raw, _ := strings.Cut(model, "/")
				slug := model
				if prefix == "chatgpt" {
					slug = raw
				}
				allowed := slices.Contains(tc.models, slug)
				w := request(t, g, http.MethodPost, codexPath+"/responses", fmt.Sprintf(`{"model":%q}`, model))
				c := openWS(t, g)
				sendWS(t, c, wsObject{"type": "response.create", "model": model})
				event := nextWS(t, c)
				_ = c.CloseNow()
				if !allowed {
					status, code := http.StatusBadRequest, "invalid_request"
					if prefix == tc.unavailable {
						status, code = http.StatusServiceUnavailable, "provider_unavailable"
						if !strings.Contains(w.Body.String(), "provider credential is unavailable") {
							t.Errorf("missing credential HTTP error: %s", w.Body.String())
						}
					}
					wsDetail, _ := event["error"].(wsObject)
					if w.Code != status || event["type"] != "error" || event["status"] != float64(status) || wsDetail["code"] != code {
						t.Fatalf("unavailable %s: HTTP %d, WebSocket %v, want %d and %s", model, w.Code, event, status, code)
					}
					continue
				}
				var response wsObject
				if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &response) != nil ||
					response["model"] != raw || event["model"] != raw {
					t.Fatalf("selected %s failed: HTTP %d %s, WebSocket %v", model, w.Code, w.Body, event)
				}
			}
		})
	}
}

func TestProviderSelectionRejectsInvalidNames(t *testing.T) {
	cfg := Config{APIKeyEnv: "TEST_GATEWAY_KEY", Providers: []Provider{
		{Prefix: "lithos", APIKeyEnv: "TEST_LITHOS_KEY", BaseURL: "https://lithos.example", Protocol: "responses"},
	}}
	for _, tc := range []struct{ list, message string }{
		{"", "invalid provider name"},
		{"lithos,", "invalid provider name"},
		{"openai, lithos", "invalid provider name"},
		{"lithos/path", "invalid provider name"},
		{"openai,openai", "duplicate provider"},
		{"lithos,unknown", "unknown provider"},
		{"chatgpt", "unknown provider"},
	} {
		if err := cfg.SelectProviders(tc.list); err == nil || !strings.Contains(err.Error(), tc.message) {
			t.Errorf("selection %q: got %v, want %q", tc.list, err, tc.message)
		}
	}
	if cfg.ExternalOnly || len(cfg.Providers) != 1 || cfg.Providers[0].Prefix != "lithos" {
		t.Fatalf("invalid selection changed config: %+v", cfg)
	}
	for _, prefix := range []string{"openai", "chatgpt", "one,two", "tabs\there"} {
		cfg.Providers[0].Prefix = prefix
		if err := cfg.Validate(); err == nil {
			t.Errorf("accepted invalid configured prefix %q", prefix)
		}
	}
}
