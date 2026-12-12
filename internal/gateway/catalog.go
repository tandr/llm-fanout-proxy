package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const externalCatalogTimeout = 2 * time.Second

type providerModel struct {
	ID                      string          `json:"id"`
	AvailableAccessPrograms json.RawMessage `json:"available_access_programs"`
}

type providerCatalogResult struct {
	models []providerModel
	err    error
}

func (g *Gateway) catalog(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
	defer cancel()
	externalCtx, cancelExternal := context.WithTimeout(ctx, externalCatalogTimeout)
	defer cancelExternal()

	// Give external catalogs a shared, shorter budget and start them alongside the native lookup.
	results := make(map[string]<-chan providerCatalogResult, len(g.config.Providers))
	for _, cfg := range g.config.Providers {
		up := g.providers[cfg.Prefix]
		if up.key == "" {
			continue
		}
		result := make(chan providerCatalogResult, 1)
		results[cfg.Prefix] = result
		if len(cfg.Models) != 0 {
			models := make([]providerModel, len(cfg.Models))
			for i, id := range cfg.Models {
				models[i] = providerModel{ID: id}
			}
			result <- providerCatalogResult{models: models}
			continue
		}
		go func() {
			models, err := g.fetchProviderCatalog(externalCtx, r, up)
			result <- providerCatalogResult{models: models, err: err}
		}()
	}

	catalog := map[string]json.RawMessage{}
	rows := []json.RawMessage{}
	var headers http.Header
	if !g.config.ExternalOnly {
		nativeURL, _ := parseBase(g.config.Native.BaseURL)
		nativeURL.Path = strings.TrimRight(nativeURL.Path, "/") + "/models"
		nativeURL.RawQuery = r.URL.RawQuery
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, nativeURL.String(), nil)
		if err != nil {
			writeError(w, 502, "invalid native catalog URL")
			return
		}
		req.Header = r.Header.Clone()
		req.Header.Del("X-Litellm-Api-Key")
		req.Header.Del("If-None-Match")
		req.Header.Del("If-Modified-Since")
		req.Header.Set("Accept-Encoding", "identity")
		resp, err := g.client.Do(req)
		if err != nil {
			writeError(w, 502, "native catalog request failed")
			return
		}
		defer resp.Body.Close()
		if resp.StatusCode != 200 {
			copyHeaders(w.Header(), resp.Header)
			w.WriteHeader(resp.StatusCode)
			_, _ = io.Copy(w, resp.Body)
			return
		}
		headers = resp.Header
		raw, err := readCatalog(resp.Body)
		if err != nil {
			writeError(w, 502, "native "+err.Error())
			return
		}
		if json.Unmarshal(raw, &catalog) != nil || catalog == nil {
			writeError(w, 502, "native model catalog is invalid")
			return
		}
		if json.Unmarshal(catalog["models"], &rows) != nil || rows == nil {
			writeError(w, 502, "native model catalog has no models array")
			return
		}
	}
	seen := map[string]bool{}
	var instructions json.RawMessage
	var messages json.RawMessage
	nativePrograms := map[string][]string{}
	for i, row := range rows {
		var m map[string]json.RawMessage
		if json.Unmarshal(row, &m) != nil {
			continue
		}
		var slug string
		_ = json.Unmarshal(m["slug"], &slug)
		if slug != "" {
			seen[slug] = true
			if programs, present := m["available_access_programs"]; present {
				captureDaybreakProgram(programs, slug, nativePrograms, false)
				if modelDaybreakPolicy(g.config.Native.ModelOverrides, slug) == daybreakDisabled {
					delete(m, "available_access_programs")
					rows[i], _ = json.Marshal(m)
				}
			}
		}
		var text string
		if len(instructions) == 0 && json.Unmarshal(m["base_instructions"], &text) == nil && text != "" {
			instructions = m["base_instructions"]
		}
		if len(messages) == 0 {
			var value map[string]json.RawMessage
			if json.Unmarshal(m["model_messages"], &value) == nil && json.Unmarshal(value["instructions_template"], &text) == nil && text != "" {
				messages = m["model_messages"]
			}
		}
	}
	if !g.config.ExternalOnly {
		g.daybreakCatalog.remember(daybreakCaller(nil, r.Header), nativePrograms)
	}
	var firstExternalError error
	var externalCatalogAvailable bool
	for _, cfg := range g.config.Providers {
		result := results[cfg.Prefix]
		if result == nil {
			continue
		}
		up := g.providers[cfg.Prefix]
		discovered := waitForProviderCatalog(externalCtx, result)
		if discovered.err != nil {
			g.daybreakCatalog.remember(daybreakCaller(up, r.Header), nil)
			if firstExternalError == nil {
				firstExternalError = fmt.Errorf("provider %s %w", cfg.Prefix, discovered.err)
			}
			continue
		}
		externalCatalogAvailable = true
		programs := map[string][]string{}
		chat := cfg.Protocol == "chat_completions"
		for _, model := range discovered.models {
			id := cfg.Prefix + "/" + model.ID
			if seen[id] {
				continue
			}
			seen[id] = true
			row := catalogRow(id, cfg)
			if !chat || modelDaybreakPolicy(cfg.ModelOverrides, model.ID).enabled() {
				captureDaybreakProgram(model.AvailableAccessPrograms, model.ID, programs, chat)
				if chat && len(programs[model.ID]) > 0 {
					row["available_access_programs"] = map[string][]string{"cyber": programs[model.ID]}
				}
			}
			if len(instructions) > 0 {
				row["base_instructions"] = instructions
			}
			if len(messages) > 0 {
				row["model_messages"] = messages
			}
			encoded, _ := json.Marshal(row)
			rows = append(rows, encoded)
		}
		g.daybreakCatalog.remember(daybreakCaller(up, r.Header), programs)
	}
	if g.config.ExternalOnly && !externalCatalogAvailable && firstExternalError != nil {
		writeError(w, http.StatusBadGateway, firstExternalError.Error())
		return
	}
	catalog["models"], _ = json.Marshal(rows)
	body, _ := json.Marshal(catalog)
	copyHeaders(w.Header(), headers)
	for _, name := range []string{"Content-Length", "Content-Encoding", "Etag", "Last-Modified", "Content-Md5", "Digest", "Content-Range"} {
		w.Header().Del(name)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(200)
	_, _ = w.Write(body)
}
func (g *Gateway) fetchProviderCatalog(ctx context.Context, r *http.Request, up *upstream) ([]providerModel, error) {
	u := *up.base
	u.Path = strings.TrimRight(u.Path, "/") + "/models"
	query := r.URL.Query()
	query.Del("client_version")
	u.RawQuery = query.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, errors.New("catalog URL is invalid")
	}
	req.Header = providerHeaders(r.Header, up.key)
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := g.client.Do(req)
	if err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return nil, errors.New("catalog lookup timed out")
		}
		return nil, errors.New("catalog request failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("catalog returned HTTP %d", resp.StatusCode)
	}
	raw, err := readCatalog(resp.Body)
	if err != nil {
		return nil, err
	}
	var body struct {
		Data []providerModel `json:"data"`
	}
	if json.Unmarshal(raw, &body) != nil || body.Data == nil {
		return nil, errors.New("model catalog is invalid")
	}
	for _, model := range body.Data {
		if model.ID == "" {
			return nil, errors.New("catalog contains empty model ID")
		}
	}
	return body.Data, nil
}

func waitForProviderCatalog(ctx context.Context, done <-chan providerCatalogResult) providerCatalogResult {
	select {
	case result := <-done:
		return result
	case <-ctx.Done():
		// A completed catalog stays usable after another provider spent the budget.
		select {
		case result := <-done:
			return result
		default:
			return providerCatalogResult{err: errors.New("catalog lookup timed out")}
		}
	}
}

func readCatalog(r io.Reader) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(r, catalogLimit+1))
	if err != nil {
		return nil, fmt.Errorf("model catalog could not be read")
	}
	if len(b) > catalogLimit {
		return nil, fmt.Errorf("model catalog exceeds 16 MiB")
	}
	return b, nil
}
func copyHeaders(dst, src http.Header) {
	for _, connection := range src.Values("Connection") {
		for _, name := range strings.Split(connection, ",") {
			src.Del(strings.TrimSpace(name))
		}
	}
	for name, values := range src {
		switch http.CanonicalHeaderKey(name) {
		case "Connection", "Proxy-Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade":
			continue
		}
		dst[name] = append([]string(nil), values...)
	}
}
func catalogRow(id string, cfg Provider) map[string]any {
	row := map[string]any{"slug": id, "display_name": id, "description": nil, "supported_reasoning_levels": []any{}, "shell_type": "unified_exec", "visibility": "list", "supported_in_api": true, "priority": 100, "availability_nux": nil, "upgrade": nil, "support_verbosity": false, "default_verbosity": nil, "apply_patch_tool_type": "freeform", "truncation_policy": map[string]any{"mode": "tokens", "limit": 10000}, "experimental_supported_tools": []any{}, "input_modalities": []string{"text"}, "supports_reasoning_summary_parameter": false, "supports_search_tool": false, "use_responses_lite": false, "multi_agent_version": "v2"}
	// Codex requires an instruction template even without a native catalog to inherit.
	row["base_instructions"] = "You are a coding assistant. Follow the user's instructions and use the available tools to complete their request."
	rawID := strings.TrimPrefix(id, cfg.Prefix+"/")
	if override := modelOverride(cfg.ModelOverrides, rawID); override != nil {
		if override.ContextWindow > 0 {
			row["context_window"] = override.ContextWindow
		}
		levels := []any{}
		for _, level := range override.ReasoningLevels {
			levels = append(levels, map[string]string{"effort": level, "description": level})
		}
		row["supported_reasoning_levels"] = levels
		if len(override.ReasoningLevels) > 0 {
			row["default_reasoning_level"] = override.ReasoningLevels[0]
		}
	}
	return row
}
