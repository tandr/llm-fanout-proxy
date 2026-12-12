package gateway

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestCatalogIsolatesExternalFailures(t *testing.T) {
	var failure atomic.Bool
	var slowRequests atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case codexPath + "/models":
			_, _ = io.WriteString(w, `{"models":[{"slug":"gpt-test"}]}`)
		case "/working/models":
			_, _ = io.WriteString(w, `{"data":[{"id":"available"}]}`)
		case "/auth/models":
			if failure.Load() {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			_, _ = io.WriteString(w, `{"data":[{"id":"red","available_access_programs":{"cyber":["daybreak_red"]}}]}`)
		case "/auth/responses":
			_, _ = io.Copy(w, r.Body)
		case "/transport/models":
			if failure.Load() {
				conn, _, err := w.(http.Hijacker).Hijack()
				if err != nil {
					t.Error(err)
					return
				}
				_ = conn.Close()
				return
			}
			_, _ = io.WriteString(w, `{"data":[]}`)
		case "/slow1/models", "/slow2/models":
			if failure.Load() {
				slowRequests.Add(1)
				<-r.Context().Done()
				return
			}
			_, _ = io.WriteString(w, `{"data":[]}`)
		default:
			t.Errorf("unexpected upstream request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer backend.Close()

	t.Setenv("TEST_GATEWAY_KEY", "gateway-secret")
	t.Setenv("TEST_PROVIDER_KEY", "provider-secret")
	cfg := Config{APIKeyEnv: "TEST_GATEWAY_KEY", Native: NativeConfig{BaseURL: backend.URL + codexPath}}
	for _, prefix := range []string{"slow1", "working", "slow2", "auth", "transport"} {
		cfg.Providers = append(cfg.Providers, Provider{
			Prefix: prefix, BaseURL: backend.URL + "/" + prefix, APIKeyEnv: "TEST_PROVIDER_KEY", Protocol: "responses",
		})
	}
	g, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()

	assertCatalog := func(want ...string) {
		t.Helper()
		w := request(t, g, http.MethodGet, codexPath+"/models", "")
		var body struct{ Models []struct{ Slug string } }
		if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &body) != nil {
			t.Fatalf("catalog %d %s", w.Code, w.Body)
		}
		var slugs []string
		for _, row := range body.Models {
			slugs = append(slugs, row.Slug)
		}
		if !slices.Equal(slugs, want) {
			t.Fatalf("catalog slugs %v, want %v", slugs, want)
		}
	}
	assertRed := func(want bool) {
		t.Helper()
		w := request(t, g, http.MethodPost, codexPath+"/responses", `{"model":"auth/red","access_programs":{"cyber":"daybreak_red"}}`)
		if w.Code != http.StatusOK || strings.Contains(w.Body.String(), "daybreak_red") != want {
			t.Fatalf("provider response %d %s, want Daybreak present = %t", w.Code, w.Body, want)
		}
	}

	assertCatalog("gpt-test", "working/available", "auth/red")
	assertRed(true)
	failure.Store(true)
	start := time.Now()
	assertCatalog("gpt-test", "working/available")
	if elapsed := time.Since(start); elapsed >= externalCatalogTimeout+1500*time.Millisecond {
		t.Errorf("parallel lookups took %s with a %s budget", elapsed, externalCatalogTimeout)
	}
	if reached := slowRequests.Load(); reached != 2 {
		t.Errorf("slow lookups started = %d, want 2", reached)
	}
	assertRed(false)
}
