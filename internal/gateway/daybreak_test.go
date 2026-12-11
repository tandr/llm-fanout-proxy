package gateway

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/coder/websocket"
)

func TestDaybreakHTTPAndCatalog(t *testing.T) {
	echo := func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(w, r.Body)
	}
	g, _, _ := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			echo(w, r)
			return
		}
		_, _ = io.WriteString(w, `{"models":[
			{"slug":"red","available_access_programs":{"cyber":["standard","daybreak_red"]}},
			{"slug":"blue","available_access_programs":{"cyber":["daybreak_red","daybreak_blue"]}},
			{"slug":"unavailable","available_access_programs":{"cyber":["standard"]}},
			{"slug":"ordinary","available_access_programs":{"cyber":["standard","daybreak_blue"]}},
			{"slug":"untouched","available_access_programs":{"cyber":["standard","daybreak_blue"]}}
		]}`)
	}, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = io.WriteString(w, `{"data":[{"id":"namespace/red","available_access_programs":{"cyber":["daybreak_red"]}},{"id":"not-advertised"}]}`)
			return
		}
		echo(w, r)
	}, "responses")
	enabled, disabled := true, false
	g.config.Native.ModelOverrides = []ModelOverride{
		{Pattern: "red", Daybreak: &enabled},
		{Pattern: "blue", Daybreak: &enabled},
		{Pattern: "unavailable", Daybreak: &enabled},
		{Pattern: "untouched"},
		{Pattern: "*", Daybreak: &disabled},
	}
	external := []ModelOverride{{Pattern: "namespace/*", Daybreak: &enabled}, {Pattern: "not-advertised", Daybreak: &enabled}}
	g.config.Providers[0].ModelOverrides = external
	g.providers["vendor"].config.ModelOverrides = external
	catalog := request(t, g, http.MethodGet, codexPath+"/models", "")
	var parsed struct {
		Models []map[string]json.RawMessage
	}
	if catalog.Code != http.StatusOK || json.Unmarshal(catalog.Body.Bytes(), &parsed) != nil || len(parsed.Models) != 7 {
		t.Fatalf("catalog %d %s", catalog.Code, catalog.Body)
	}
	wantPrograms := map[string]string{
		`"red"`:         `{"cyber":["standard","daybreak_red"]}`,
		`"blue"`:        `{"cyber":["daybreak_red","daybreak_blue"]}`,
		`"unavailable"`: `{"cyber":["standard"]}`,
		`"untouched"`:   `{"cyber":["standard","daybreak_blue"]}`,
	}
	for _, model := range parsed.Models {
		slug := string(model["slug"])
		if got, want := string(model["available_access_programs"]), wantPrograms[slug]; got != want {
			t.Errorf("model %s access programs = %q, want %q", slug, got, want)
		}
	}

	for _, tc := range []struct {
		name, model, explicit, otherAccount, want string
		forbidden                                 bool
	}{
		{name: "prefer advertised Red", model: "chatgpt/red", want: daybreakRed},
		{name: "prefer Blue over Red", model: "blue", want: daybreakBlue},
		{name: "use only own account catalog", model: "red", otherAccount: "second-account", want: daybreakBlue},
		{name: "respect unavailable catalog", model: "unavailable", forbidden: true},
		{name: "leave explicit choice to backend", model: "unavailable", explicit: daybreakRed, want: daybreakRed},
		{name: "preserve explicit standard when enabled", model: "red", explicit: "standard", want: "standard"},
		{name: "preserve required standard when disabled", model: "ordinary", explicit: "standard", want: "standard"},
		{name: "omit when disabled", model: "ordinary"},
		{name: "reject Daybreak when disabled", model: "ordinary", explicit: daybreakRed, forbidden: true},
		{name: "first matching rule with no setting", model: "untouched", explicit: daybreakBlue, want: daybreakBlue},
		{name: "external namespaced raw ID", model: "vendor/namespace/red", want: daybreakRed},
		{name: "external without catalog metadata", model: "vendor/not-advertised", want: daybreakBlue},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := wsObject{"model": tc.model, "input": []any{}}
			if tc.explicit != "" {
				payload["access_programs"] = wsObject{"cyber": tc.explicit}
			}
			body, _ := json.Marshal(payload)
			r := httptest.NewRequest(http.MethodPost, codexPath+"/responses", strings.NewReader(string(body)))
			r.Header.Set("X-Litellm-Api-Key", "gateway-secret")
			r.Header.Set("Authorization", "Bearer native-secret")
			r.Header.Set("ChatGPT-Account-ID", "account")
			if tc.otherAccount != "" {
				r.Header.Set("ChatGPT-Account-ID", tc.otherAccount)
			}
			w := httptest.NewRecorder()
			g.ServeHTTP(w, r)
			if tc.forbidden {
				if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "Daybreak") {
					t.Fatalf("expected Daybreak error, got %d %s", w.Code, w.Body)
				}
				return
			}
			var forwarded wsObject
			if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &forwarded) != nil {
				t.Fatalf("responses %d %s", w.Code, w.Body)
			}
			programs, _ := forwarded["access_programs"].(map[string]any)
			_, present := forwarded["access_programs"]
			if tc.want == "" && present || tc.want != "" && programs["cyber"] != tc.want {
				t.Errorf("wanted cyber program %q, got %s", tc.want, w.Body)
			}
			wantModel := strings.TrimPrefix(strings.TrimPrefix(tc.model, "chatgpt/"), "vendor/")
			if forwarded["model"] != wantModel {
				t.Errorf("wanted raw model ID %q, got %s", wantModel, w.Body)
			}
		})
	}
}

func TestDaybreakWebSocketModelSwitch(t *testing.T) {
	g, _, _ := setup(t, func(w http.ResponseWriter, r *http.Request) {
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
	}, nil, "")
	enabled, disabled := true, false
	g.config.Native.ModelOverrides = []ModelOverride{{Pattern: "blue", Daybreak: &enabled}, {Pattern: "*", Daybreak: &disabled}}
	c := openWS(t, g)
	sendWS(t, c, wsObject{"type": "response.create", "model": "chatgpt/blue", "generate": false})
	if event := nextWS(t, c); event["model"] != "blue" || event["generate"] != false || event["access_programs"].(map[string]any)["cyber"] != daybreakBlue {
		t.Fatal(event)
	}
	sendWS(t, c, wsObject{"type": "response.create", "model": "ordinary", "access_programs": wsObject{"cyber": daybreakBlue}})
	if event := nextWS(t, c); event["type"] != "error" || !strings.Contains(event["error"].(map[string]any)["message"].(string), "Daybreak is disabled") {
		t.Fatal(event)
	}
	sendWS(t, c, wsObject{"type": "response.create", "model": "ordinary"})
	if event := nextWS(t, c); event["model"] != "ordinary" || event["access_programs"] != nil {
		t.Fatal(event)
	}
	sendWS(t, c, wsObject{"type": "response.create", "model": "blue", "access_programs": wsObject{"cyber": "standard"}})
	if event := nextWS(t, c); event["access_programs"].(map[string]any)["cyber"] != "standard" {
		t.Fatal(event)
	}
}

func TestDaybreakChatBridgeRejectsExplicitPrograms(t *testing.T) {
	g, _, _ := setup(t, func(http.ResponseWriter, *http.Request) { t.Error("native route used") }, func(http.ResponseWriter, *http.Request) {
		t.Error("unsupported request reached chat upstream")
	}, "chat_completions")
	disabled := false
	g.providers["vendor"].config.ModelOverrides = []ModelOverride{{Pattern: "*", Daybreak: &disabled}}
	w := request(t, g, http.MethodPost, codexPath+"/responses", `{"model":"vendor/chat","input":"hello","access_programs":{"cyber":"standard"}}`)
	if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "access_programs") {
		t.Fatalf("responses %d %s", w.Code, w.Body)
	}
	c := openWS(t, g)
	sendWS(t, c, wsObject{"type": "response.create", "model": "vendor/chat", "input": "hello", "access_programs": wsObject{"cyber": "standard"}})
	if event := terminalWS(t, c); event["type"] != "error" {
		t.Fatal(event)
	}
}
