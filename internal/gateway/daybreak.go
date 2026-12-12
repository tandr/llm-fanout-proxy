package gateway

import (
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
)

const daybreakBlue = "daybreak_blue"
const daybreakRed = "daybreak_red"
const standardCyberProgram = "standard"

type daybreakCatalog struct {
	models   map[string][]string
	observed time.Time
}

type daybreakCatalogCache struct {
	sync.RWMutex
	byCaller map[[sha256.Size]byte]daybreakCatalog
}

func daybreakCaller(up *upstream, headers http.Header) [sha256.Size]byte {
	if up != nil {
		// External requests always use the provider's configured credential.
		return sha256.Sum256([]byte("provider\x00" + up.config.Prefix))
	}
	return sha256.Sum256([]byte(strings.Join([]string{
		"native", headers.Get("Authorization"), headers.Get("ChatGPT-Account-ID"),
		headers.Get("OpenAI-Organization"), headers.Get("OpenAI-Project"), headers.Get("Cookie"),
	}, "\x00")))
}

func (c *daybreakCatalogCache) remember(caller [sha256.Size]byte, models map[string][]string) {
	c.Lock()
	defer c.Unlock()
	if len(models) == 0 {
		delete(c.byCaller, caller)
		return
	}
	if c.byCaller == nil {
		c.byCaller = make(map[[sha256.Size]byte]daybreakCatalog)
	}
	const maxCallers = 32
	if _, exists := c.byCaller[caller]; !exists && len(c.byCaller) >= maxCallers {
		var oldest [sha256.Size]byte
		var observed time.Time
		for key, entry := range c.byCaller {
			if observed.IsZero() || entry.observed.Before(observed) {
				oldest, observed = key, entry.observed
			}
		}
		delete(c.byCaller, oldest)
	}
	c.byCaller[caller] = daybreakCatalog{models: models, observed: time.Now()}
}

func (c *daybreakCatalogCache) advertised(caller [sha256.Size]byte, model, program string) bool {
	c.RLock()
	defer c.RUnlock()
	return slices.Contains(c.byCaller[caller].models[model], program)
}

func (c *daybreakCatalogCache) preferred(caller [sha256.Size]byte, model string) string {
	c.RLock()
	defer c.RUnlock()
	for _, program := range []string{daybreakBlue, daybreakRed} {
		if slices.Contains(c.byCaller[caller].models[model], program) {
			return program
		}
	}
	return ""
}

func captureDaybreakProgram(raw json.RawMessage, model string, programs map[string][]string, includeStandard bool) {
	const maxModels = 512
	if len(programs) >= maxModels {
		return
	}
	var available struct {
		Cyber []string `json:"cyber"`
	}
	if json.Unmarshal(raw, &available) != nil || available.Cyber == nil {
		return
	}
	for _, program := range available.Cyber {
		if program == daybreakBlue || program == daybreakRed || (includeStandard && program == standardCyberProgram) {
			programs[model] = append(programs[model], program)
		}
	}
}

func modelDaybreakPolicy(overrides []ModelOverride, model string) daybreakPolicy {
	if override := modelOverride(overrides, model); override != nil {
		return override.Daybreak
	}
	return ""
}

func (c *daybreakCatalogCache) selectCyberProgram(caller [sha256.Size]byte, model, requested string, policy daybreakPolicy) string {
	if requested != "" {
		forced := policy == daybreakForce && (requested == daybreakBlue || requested == daybreakRed || requested == standardCyberProgram)
		if policy != daybreakDisabled && (forced || c.advertised(caller, model, requested)) {
			return requested
		}
		return ""
	}
	if policy.enabled() {
		if program := c.preferred(caller, model); program != "" {
			return program
		}
		if policy == daybreakForce {
			return daybreakBlue
		}
	}
	return ""
}

func (g *Gateway) applyModelDaybreak(payload map[string]json.RawMessage, model string, up *upstream, headers http.Header) bool {
	overrides := g.config.Native.ModelOverrides
	if up != nil {
		overrides = up.config.ModelOverrides
	}
	policy := modelDaybreakPolicy(overrides, model)
	caller := daybreakCaller(up, headers)
	if raw, present := payload["access_programs"]; present {
		var selection struct {
			Cyber string `json:"cyber"`
		}
		if json.Unmarshal(raw, &selection) != nil || !strings.HasPrefix(selection.Cyber, "daybreak_") ||
			g.daybreakCatalog.selectCyberProgram(caller, model, selection.Cyber, policy) != "" {
			return false
		}
		var programs map[string]json.RawMessage
		if json.Unmarshal(raw, &programs) == nil {
			delete(programs, "cyber")
			if len(programs) == 0 {
				delete(payload, "access_programs")
			} else {
				payload["access_programs"], _ = json.Marshal(programs)
			}
		}
		return true
	}
	program := g.daybreakCatalog.selectCyberProgram(caller, model, "", policy)
	if program == "" {
		return false
	}
	payload["access_programs"], _ = json.Marshal(map[string]string{"cyber": program})
	return true
}
