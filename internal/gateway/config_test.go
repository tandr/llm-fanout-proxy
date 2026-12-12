package gateway

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadYAML(t *testing.T) {
	file := filepath.Join(t.TempDir(), "config.yaml")
	text := `api_key_env: GATEWAY_KEY
native:
  model_overrides:
    - pattern: preferred-model
      daybreak: true
    - pattern: "*"
      daybreak: false
providers:
  - prefix: vendor
    base_url: https://example.test/v1
    api_key_env: PROVIDER_KEY
    protocol: chat_completions
    models: [namespace/model]
    model_overrides:
      - pattern: deepseek-ai/DeepSeek-V4.1-Flash*
        daybreak: true
        context_window: 1048576
        reasoning_levels: [none, low, medium, high, xhigh, max]
      - pattern: your-compatible-model
        daybreak: force
      - pattern: another-model
        daybreak: yes
`
	if err := os.WriteFile(file, []byte(text), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(file)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Listen != "127.0.0.1:8765" || cfg.Native.BaseURL != "https://chatgpt.com/backend-api/codex" || cfg.Providers[0].ModelOverrides[0].ContextWindow != 1048576 {
		t.Fatalf("decoded %+v", cfg)
	}
	if models := cfg.Providers[0].Models; len(models) != 1 || models[0] != "namespace/model" {
		t.Fatalf("decoded models %v", models)
	}
	for index, want := range []daybreakPolicy{daybreakEnabled, daybreakDisabled} {
		configured := cfg.Native.ModelOverrides[index].Daybreak
		if configured != want {
			t.Fatalf("rule %d lost Daybreak setting", index)
		}
	}
	for index, want := range []daybreakPolicy{daybreakEnabled, daybreakForce, daybreakEnabled} {
		if got := cfg.Providers[0].ModelOverrides[index].Daybreak; got != want {
			t.Fatalf("provider rule %d daybreak = %q, want %q", index, got, want)
		}
	}
	for _, text := range []string{
		"api_key_env: KEY\nunknown: 1\n",
		"api_key_env: FIRST\napi_key_env: SECOND\n",
		"api_key_env: KEY\n---\napi_key_env: OTHER\n",
		"api_key_env: KEY\n---\n",
		"api_key_env: BAD-ENV-NAME\n",
		"api_key_env: KEY\nproviders:\n  - prefix: vendor\n    base_url: https://example.test\n    api_key_env: BAD-NAME\n    protocol: responses\n",
		strings.Replace(text, "models: [namespace/model]", "models: ['']", 1),
		strings.Replace(text, "models: [namespace/model]", "models: ['two words']", 1),
		strings.Replace(text, "models: [namespace/model]", "models: [model, model]", 1),
		strings.Replace(text, "models: [namespace/model]", "models: [null]", 1),
		strings.Replace(text, "daybreak: force", "daybreak: auto", 1),
		strings.Replace(text, "daybreak: force", "daybreak: 1", 1),
		strings.Replace(text, "daybreak: force", "daybreak: [true]", 1),
		"api_key_env: KEY\n" + strings.Repeat(" ", 1<<20) + "invalid: trailing\n",
	} {
		if err := os.WriteFile(file, []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := Load(file); err == nil {
			t.Errorf("accepted invalid YAML/config prefix %.80q", text)
		}
	}
}
