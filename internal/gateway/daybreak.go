package gateway

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
)

const daybreakBlue = "daybreak_blue"
const daybreakRed = "daybreak_red"

type daybreakCatalog struct {
	models   map[string]string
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

func (c *daybreakCatalogCache) remember(caller [sha256.Size]byte, models map[string]string) {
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

func (c *daybreakCatalogCache) preferred(caller [sha256.Size]byte, model string) string {
	c.RLock()
	defer c.RUnlock()
	if program, observed := c.byCaller[caller].models[model]; observed {
		return program
	}
	return daybreakBlue
}

func captureDaybreakProgram(raw json.RawMessage, override *ModelOverride, model string, programs map[string]string) {
	const maxModels = 512
	if override == nil || override.Daybreak == nil || !*override.Daybreak || len(programs) >= maxModels {
		return
	}
	var available struct {
		Cyber []string `json:"cyber"`
	}
	if json.Unmarshal(raw, &available) != nil || available.Cyber == nil {
		return
	}
	switch {
	case slices.Contains(available.Cyber, daybreakBlue):
		programs[model] = daybreakBlue
	case slices.Contains(available.Cyber, daybreakRed):
		programs[model] = daybreakRed
	default:
		programs[model] = ""
	}
}

func (g *Gateway) applyModelDaybreak(payload map[string]json.RawMessage, model string, up *upstream, headers http.Header) (bool, error) {
	overrides := g.config.Native.ModelOverrides
	if up != nil {
		if up.config.Protocol != "responses" {
			return false, nil
		}
		overrides = up.config.ModelOverrides
	}
	override := modelOverride(overrides, model)
	if override == nil || override.Daybreak == nil {
		return false, nil
	}
	if raw, present := payload["access_programs"]; present {
		var selection struct {
			Cyber string `json:"cyber"`
		}
		if !*override.Daybreak && json.Unmarshal(raw, &selection) == nil && strings.HasPrefix(selection.Cyber, "daybreak_") {
			return false, fmt.Errorf("Daybreak is disabled for model %q", model)
		}
		return false, nil
	}
	if !*override.Daybreak {
		return false, nil
	}
	program := g.daybreakCatalog.preferred(daybreakCaller(up, headers), model)
	if program == "" {
		return false, fmt.Errorf("the upstream catalog does not advertise Daybreak for model %q", model)
	}
	payload["access_programs"], _ = json.Marshal(map[string]string{"cyber": program})
	return true, nil
}
