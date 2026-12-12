package gateway

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"path"
	"regexp"
	"strings"
	"time"
	"unicode"

	"go.yaml.in/yaml/v3"
)

type Config struct {
	Listen       string       `yaml:"listen"`
	APIKeyEnv    string       `yaml:"api_key_env"`
	Native       NativeConfig `yaml:"native"`
	Providers    []Provider   `yaml:"providers"`
	ExternalOnly bool         `yaml:"-"`
	NativeOnly   bool         `yaml:"-"`
}
type NativeConfig struct {
	BaseURL        string            `yaml:"base_url"`
	CacheRewarm    CacheRewarmConfig `yaml:"cache_rewarm,omitempty"`
	ModelOverrides []ModelOverride   `yaml:"model_overrides,omitempty"`
}
type Provider struct {
	Prefix         string            `yaml:"prefix"`
	BaseURL        string            `yaml:"base_url"`
	APIKeyEnv      string            `yaml:"api_key_env"`
	Protocol       string            `yaml:"protocol"`
	Models         modelIDs          `yaml:"models,omitempty"`
	CacheRewarm    CacheRewarmConfig `yaml:"cache_rewarm,omitempty"`
	ModelOverrides []ModelOverride   `yaml:"model_overrides,omitempty"`
}
type modelIDs []string

func (ids *modelIDs) UnmarshalYAML(node *yaml.Node) error {
	if err := node.Decode((*[]string)(ids)); err != nil {
		return err
	}
	// The YAML decoder drops null sequence entries when decoding string slices.
	if len(*ids) != len(node.Content) {
		return fmt.Errorf("models must contain nonempty IDs")
	}
	return nil
}

type ModelOverride struct {
	Pattern         string            `yaml:"pattern"`
	ContextWindow   int               `yaml:"context_window,omitempty"`
	ReasoningLevels []string          `yaml:"reasoning_levels,omitempty"`
	Daybreak        daybreakPolicy    `yaml:"daybreak,omitempty"`
	CacheRewarm     CacheRewarmConfig `yaml:"cache_rewarm,omitempty"`
}

type daybreakPolicy string

const (
	daybreakEnabled  daybreakPolicy = "true"
	daybreakDisabled daybreakPolicy = "false"
	daybreakForce    daybreakPolicy = "force"
)

func (p *daybreakPolicy) UnmarshalYAML(node *yaml.Node) error {
	if node.Tag == "!!str" && node.Value == string(daybreakForce) {
		*p = daybreakForce
		return nil
	}
	var enabled bool
	if err := node.Decode(&enabled); err != nil {
		return fmt.Errorf("daybreak must be true, false, or force")
	}
	*p = daybreakDisabled
	if enabled {
		*p = daybreakEnabled
	}
	return nil
}

func (p daybreakPolicy) enabled() bool {
	return p == daybreakEnabled || p == daybreakForce
}

type CacheRewarmConfig struct {
	Interval *time.Duration `yaml:"interval,omitempty"`
	MaxPings *int           `yaml:"max_pings,omitempty"`
}

func (c CacheRewarmConfig) with(override CacheRewarmConfig) CacheRewarmConfig {
	if override.Interval != nil {
		c.Interval = override.Interval
	}
	if override.MaxPings != nil {
		c.MaxPings = override.MaxPings
	}
	return c
}

func (c CacheRewarmConfig) forModel(overrides []ModelOverride, model string) CacheRewarmConfig {
	if override := modelOverride(overrides, model); override != nil {
		return c.with(override.CacheRewarm)
	}
	return c
}

func (c CacheRewarmConfig) enabled() bool {
	return c.MaxPings != nil && *c.MaxPings > 0
}

func (c CacheRewarmConfig) validate(responses bool) error {
	if (c.Interval != nil && *c.Interval < 0) || (c.MaxPings != nil && *c.MaxPings < 0) {
		return fmt.Errorf("cache_rewarm interval and max_pings must be nonnegative")
	}
	if c.enabled() {
		if !responses {
			return fmt.Errorf("cache_rewarm requires a Responses provider that supports prewarming")
		}
		if c.Interval == nil || *c.Interval == 0 {
			return fmt.Errorf("cache_rewarm needs a positive interval when max_pings is positive")
		}
	}
	return nil
}

var envName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

const nativeBaseURL = "https://chatgpt.com/backend-api/codex"
const nativeProvider = "openai"

func Load(path string) (Config, error) {
	return load(path, Config{})
}

func LoadNative(path string) (Config, error) {
	return load(path, Config{NativeOnly: true})
}

func load(path string, cfg Config) (Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return cfg, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, (1<<20)+1))
	if err != nil {
		return cfg, err
	}
	if len(data) > 1<<20 {
		return cfg, fmt.Errorf("config exceeds 1 MiB")
	}
	d := yaml.NewDecoder(bytes.NewReader(data))
	d.KnownFields(true)
	if err := d.Decode(&cfg); err != nil {
		return cfg, fmt.Errorf("config: %w", err)
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return cfg, fmt.Errorf("config must contain exactly one YAML document")
	}
	return cfg, cfg.Validate()
}

func (c *Config) Validate() error {
	if c.Listen == "" {
		c.Listen = "127.0.0.1:8765"
	}
	host, _, err := net.SplitHostPort(c.Listen)
	if err != nil || (host != "localhost" && (net.ParseIP(host) == nil || !net.ParseIP(host).IsLoopback())) {
		return fmt.Errorf("listen must be a loopback host:port")
	}
	if c.Native.BaseURL == "" {
		c.Native.BaseURL = nativeBaseURL
	}
	if c.NativeOnly {
		if c.ExternalOnly || strings.TrimSuffix(c.Native.BaseURL, "/") != nativeBaseURL {
			return fmt.Errorf("native-only requires the default ChatGPT base URL and cannot serve external providers")
		}
		c.APIKeyEnv = ""
		c.Providers = nil
	} else if !envName.MatchString(c.APIKeyEnv) {
		return fmt.Errorf("api_key_env must be an environment variable name")
	}
	if _, err := parseBase(c.Native.BaseURL); err != nil {
		return fmt.Errorf("native base_url: %w", err)
	}
	if err := validateModelSettings(c.Native.CacheRewarm, c.Native.ModelOverrides, true); err != nil {
		return fmt.Errorf("native: %w", err)
	}
	seen := map[string]bool{nativeProvider: true, "chatgpt": true}
	for _, p := range c.Providers {
		if !validProviderPrefix(p.Prefix) || seen[p.Prefix] {
			return fmt.Errorf("invalid or duplicate provider prefix %q", p.Prefix)
		}
		seen[p.Prefix] = true
		if _, err := parseBase(p.BaseURL); err != nil {
			return fmt.Errorf("provider %s base_url: %w", p.Prefix, err)
		}
		if !envName.MatchString(p.APIKeyEnv) {
			return fmt.Errorf("provider %s api_key_env must be an environment variable name", p.Prefix)
		}
		switch p.Protocol {
		case "responses", "chat_completions":
		default:
			return fmt.Errorf("provider %s has unsupported protocol %q", p.Prefix, p.Protocol)
		}
		seenModels := make(map[string]bool, len(p.Models))
		for _, id := range p.Models {
			if id == "" || strings.IndexFunc(id, unicode.IsSpace) >= 0 {
				return fmt.Errorf("provider %s model ID %q must be nonempty and contain no whitespace", p.Prefix, id)
			}
			if seenModels[id] {
				return fmt.Errorf("provider %s has duplicate model ID %q", p.Prefix, id)
			}
			seenModels[id] = true
		}
		if err := validateModelSettings(p.CacheRewarm, p.ModelOverrides, p.Protocol == "responses"); err != nil {
			return fmt.Errorf("provider %s: %w", p.Prefix, err)
		}
	}
	return nil
}

// SelectProviders restricts the gateway to a comma-separated list before upstreams are created.
func (c *Config) SelectProviders(list string) error {
	if c.NativeOnly || c.ExternalOnly {
		return fmt.Errorf("provider selection cannot be combined with native-only or external-only")
	}
	prefixes := strings.Split(list, ",")
	selected := make(map[string]bool, len(prefixes))
	for _, prefix := range prefixes {
		if !validProviderPrefix(prefix) {
			return fmt.Errorf("invalid provider name %q in -providers", prefix)
		}
		if selected[prefix] {
			return fmt.Errorf("duplicate provider %q in -providers", prefix)
		}
		selected[prefix] = true
	}

	includeNative := selected[nativeProvider]
	delete(selected, nativeProvider)
	providers := make([]Provider, 0, len(selected))
	for _, provider := range c.Providers {
		if selected[provider.Prefix] {
			providers = append(providers, provider)
			delete(selected, provider.Prefix)
		}
	}
	for _, prefix := range prefixes {
		if selected[prefix] {
			return fmt.Errorf("unknown provider %q in -providers", prefix)
		}
	}

	c.Providers = providers
	c.ExternalOnly = !includeNative
	return nil
}

func validProviderPrefix(prefix string) bool {
	return prefix != "" && !strings.ContainsAny(prefix, ",/\\?#") && strings.IndexFunc(prefix, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	}) < 0
}

func validateModelSettings(rewarm CacheRewarmConfig, overrides []ModelOverride, responses bool) error {
	if err := rewarm.validate(responses); err != nil {
		return err
	}
	for _, m := range overrides {
		if _, err := path.Match(m.Pattern, ""); err != nil || m.Pattern == "" || m.ContextWindow < 0 {
			return fmt.Errorf("invalid model override")
		}
		for _, level := range m.ReasoningLevels {
			switch level {
			case "none", "minimal", "low", "medium", "high", "xhigh", "max":
			default:
				return fmt.Errorf("invalid reasoning level %q", level)
			}
		}
		if err := rewarm.with(m.CacheRewarm).validate(responses); err != nil {
			return fmt.Errorf("model %q: %w", m.Pattern, err)
		}
	}
	return nil
}

func modelOverride(overrides []ModelOverride, rawID string) *ModelOverride {
	// First matching override wins, allowing specific models before family patterns.
	for i := range overrides {
		if match, _ := path.Match(overrides[i].Pattern, rawID); match {
			return &overrides[i]
		}
	}
	return nil
}

func parseBase(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("expected absolute HTTP(S) URL without credentials, query or fragment")
	}
	return u, nil
}
