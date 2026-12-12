package gateway

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestStaticProviderModels(t *testing.T) {
	t.Setenv("TEST_GATEWAY_KEY", "gateway-secret")
	t.Setenv("TEST_BEDROCK_KEY", "bedrock-secret")
	t.Setenv("TEST_OTHER_KEY", "other-secret")
	const rawID = "us.zai.glm-5.3"
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/openai/v1/responses" {
			t.Errorf("unexpected upstream request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if got := r.Header.Get("Authorization"); got != "Bearer bedrock-secret" {
			t.Errorf("provider authorization = %q", got)
		}
		_, _ = io.Copy(w, r.Body)
	}))
	defer backend.Close()

	path := filepath.Join(t.TempDir(), "fanout.yaml")
	config := fmt.Sprintf(`api_key_env: TEST_GATEWAY_KEY
native:
  base_url: %[1]s/backend-api/codex
providers:
  - prefix: bedrock
    base_url: %[1]s/openai/v1
    protocol: responses
    api_key_env: TEST_BEDROCK_KEY
    models: [%[2]s]
    model_overrides:
      - pattern: %[2]s
        context_window: 131072
        reasoning_levels: [medium, high]
  - prefix: other
    base_url: %[1]s/other
    protocol: responses
    api_key_env: TEST_OTHER_KEY
`, backend.URL, rawID)
	if err := os.WriteFile(path, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := cfg.SelectProviders("bedrock"); err != nil {
		t.Fatal(err)
	}
	g, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()

	w := request(t, g, http.MethodGet, codexPath+"/models", "")
	var catalog struct {
		Models []struct {
			Slug             string
			ContextWindow    int    `json:"context_window"`
			DefaultReasoning string `json:"default_reasoning_level"`
		}
	}
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &catalog) != nil || len(catalog.Models) != 1 {
		t.Fatalf("catalog %d %s", w.Code, w.Body)
	}
	row := catalog.Models[0]
	if row.Slug != "bedrock/"+rawID || row.ContextWindow != 131072 || row.DefaultReasoning != "medium" {
		t.Fatalf("unexpected model row %+v", row)
	}
	w = request(t, g, http.MethodPost, codexPath+"/responses", fmt.Sprintf(`{"model":%q}`, row.Slug))
	if w.Code != http.StatusOK || w.Body.String() != fmt.Sprintf(`{"model":%q}`, rawID) {
		t.Fatalf("forwarded response %d %s", w.Code, w.Body)
	}

	t.Setenv("TEST_BEDROCK_KEY", "")
	unavailable, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer unavailable.Close()
	w = request(t, unavailable, http.MethodGet, codexPath+"/models", "")
	if w.Code != http.StatusOK || w.Body.String() != `{"models":[]}` {
		t.Fatalf("catalog without provider credential %d %s", w.Code, w.Body)
	}
}
