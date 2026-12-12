package gateway

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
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
			{"slug":"force-standard","available_access_programs":{"cyber":["standard"]}},
			{"slug":"force-red","available_access_programs":{"cyber":["daybreak_red"]}},
			{"slug":"ordinary","available_access_programs":{"cyber":["standard","daybreak_blue"]}},
			{"slug":"untouched","available_access_programs":{"cyber":["standard","daybreak_blue"]}}
		]}`)
	}, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = io.WriteString(w, `{"data":[{"id":"namespace/red","available_access_programs":{"cyber":["daybreak_red"]}},{"id":"not-advertised"},{"id":"force/missing"}]}`)
			return
		}
		echo(w, r)
	}, "responses")
	g.config.Native.ModelOverrides = []ModelOverride{
		{Pattern: "red", Daybreak: daybreakEnabled},
		{Pattern: "blue", Daybreak: daybreakEnabled},
		{Pattern: "unavailable", Daybreak: daybreakEnabled},
		{Pattern: "force-*", Daybreak: daybreakForce},
		{Pattern: "untouched"},
		{Pattern: "*", Daybreak: daybreakDisabled},
	}
	external := []ModelOverride{
		{Pattern: "namespace/*", Daybreak: daybreakEnabled},
		{Pattern: "not-advertised", Daybreak: daybreakEnabled},
		{Pattern: "force/*", Daybreak: daybreakForce},
	}
	g.config.Providers[0].ModelOverrides = external
	g.providers["vendor"].config.ModelOverrides = external
	catalog := request(t, g, http.MethodGet, codexPath+"/models", "")
	var parsed struct {
		Models []map[string]json.RawMessage
	}
	if catalog.Code != http.StatusOK || json.Unmarshal(catalog.Body.Bytes(), &parsed) != nil || len(parsed.Models) != 10 {
		t.Fatalf("catalog %d %s", catalog.Code, catalog.Body)
	}
	wantPrograms := map[string]string{
		`"red"`:            `{"cyber":["standard","daybreak_red"]}`,
		`"blue"`:           `{"cyber":["daybreak_red","daybreak_blue"]}`,
		`"unavailable"`:    `{"cyber":["standard"]}`,
		`"force-standard"`: `{"cyber":["standard"]}`,
		`"force-red"`:      `{"cyber":["daybreak_red"]}`,
		`"untouched"`:      `{"cyber":["standard","daybreak_blue"]}`,
	}
	for _, model := range parsed.Models {
		slug := string(model["slug"])
		if got, want := string(model["available_access_programs"]), wantPrograms[slug]; got != want {
			t.Errorf("model %s access programs = %q, want %q", slug, got, want)
		}
	}

	for _, tc := range []struct {
		name, model, explicit, otherAccount, want string
	}{
		{name: "prefer advertised Red", model: "chatgpt/red", want: daybreakRed},
		{name: "prefer Blue over Red", model: "blue", want: daybreakBlue},
		{name: "preserve advertised Red when Blue is also available", model: "blue", explicit: daybreakRed, want: daybreakRed},
		{name: "use only own account catalog", model: "red", otherAccount: "second-account", explicit: daybreakRed},
		{name: "respect unavailable catalog", model: "unavailable"},
		{name: "strip unsupported explicit choice", model: "unavailable", explicit: daybreakRed},
		{name: "preserve explicit standard when enabled", model: "red", explicit: "standard", want: "standard"},
		{name: "preserve required standard when disabled", model: "ordinary", explicit: "standard", want: "standard"},
		{name: "omit when disabled", model: "ordinary"},
		{name: "strip advertised Daybreak when disabled", model: "ordinary", explicit: daybreakBlue},
		{name: "strip stale Daybreak for auto-review", model: "codex-auto-review", explicit: daybreakBlue},
		{name: "first matching rule with no setting", model: "untouched", explicit: daybreakBlue, want: daybreakBlue},
		{name: "external namespaced raw ID", model: "vendor/namespace/red", want: daybreakRed},
		{name: "external without catalog metadata", model: "vendor/not-advertised"},
		{name: "external preserve explicit standard", model: "vendor/namespace/red", explicit: "standard", want: "standard"},
		{name: "force fallback on negative metadata", model: "force-standard", want: daybreakBlue},
		{name: "force prefer advertised red", model: "force-red", want: daybreakRed},
		{name: "force preserve unadvertised red", model: "force-standard", explicit: daybreakRed, want: daybreakRed},
		{name: "force preserve standard opt-out", model: "force-standard", explicit: "standard", want: "standard"},
		{name: "force strips unrecognized program", model: "force-standard", explicit: "daybreak_unknown"},
		{name: "external force without metadata", model: "vendor/force/missing", want: daybreakBlue},
		{name: "external force preserves standard", model: "vendor/force/missing", explicit: "standard", want: "standard"},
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
	g.config.Native.ModelOverrides = nil
	if w := request(t, g, http.MethodGet, codexPath+"/models", ""); w.Code != http.StatusOK {
		t.Fatalf("catalog %d %s", w.Code, w.Body)
	}
	w := request(t, g, http.MethodPost, codexPath+"/responses", `{"model":"red","access_programs":{"cyber":"daybreak_red"}}`)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"cyber":"daybreak_red"`) {
		t.Fatalf("discovered explicit program without overrides: %d %s", w.Code, w.Body)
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
	g.config.Native.ModelOverrides = []ModelOverride{
		{Pattern: "blue", Daybreak: daybreakEnabled},
		{Pattern: "force", Daybreak: daybreakForce},
		{Pattern: "*", Daybreak: daybreakDisabled},
	}
	g.daybreakCatalog.remember(daybreakCaller(nil, http.Header{"Authorization": {"Bearer native-secret"}, "Chatgpt-Account-Id": {"account"}, "Cookie": {"private-cookie"}}), map[string][]string{"blue": {daybreakBlue}})
	c := openWS(t, g)
	sendWS(t, c, wsObject{"type": "response.create", "model": "chatgpt/blue", "generate": false})
	if event := nextWS(t, c); event["model"] != "blue" || event["generate"] != false || event["access_programs"].(map[string]any)["cyber"] != daybreakBlue {
		t.Fatal(event)
	}
	sendWS(t, c, wsObject{"type": "response.create", "model": "codex-auto-review", "access_programs": wsObject{"cyber": daybreakBlue, "other": "preserved"}})
	event := nextWS(t, c)
	programs, _ := event["access_programs"].(map[string]any)
	if event["model"] != "codex-auto-review" || len(programs) != 1 || programs["other"] != "preserved" {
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
	sendWS(t, c, wsObject{"type": "response.create", "model": "force"})
	if event := nextWS(t, c); event["access_programs"].(map[string]any)["cyber"] != daybreakBlue {
		t.Fatal(event)
	}
}

func TestDaybreakChatBridge(t *testing.T) {
	var withdrawn atomic.Bool
	forwarded := make(chan wsObject, 1)
	g, _, _ := setup(t, func(http.ResponseWriter, *http.Request) { t.Error("native route used") }, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/models":
			if withdrawn.Load() {
				_, _ = io.WriteString(w, `{"data":[{"id":"team/blue"}]}`)
				return
			}
			_, _ = io.WriteString(w, `{"data":[
				{"id":"team/blue","available_access_programs":{"cyber":["standard","daybreak_red","daybreak_blue","daybreak_unknown"],"other":["ignored"]}},
				{"id":"disabled","available_access_programs":{"cyber":["daybreak_blue"]}},
				{"id":"unset","available_access_programs":{"cyber":["daybreak_red"]}},
				{"id":"missing"},
				{"id":"force-missing"},
				{"id":"force-standard","available_access_programs":{"cyber":["standard"]}},
				{"id":"force-red","available_access_programs":{"cyber":["daybreak_red"]}}
			]}`)
		case "/v1/chat/completions":
			body := decodeObject(t, r)
			select {
			case forwarded <- body:
			default:
				t.Error("unexpected extra Chat Completions request")
			}
			chatAnswer(w, body, "hello")
		default:
			t.Errorf("unexpected upstream path %s", r.URL.Path)
		}
	}, "chat_completions")
	g.config.ExternalOnly = true
	overrides := []ModelOverride{
		{Pattern: "team/*", Daybreak: daybreakEnabled},
		{Pattern: "disabled", Daybreak: daybreakDisabled},
		{Pattern: "missing", Daybreak: daybreakEnabled},
		{Pattern: "force-*", Daybreak: daybreakForce},
	}
	g.config.Providers[0].ModelOverrides = overrides
	g.providers["vendor"].config.ModelOverrides = overrides

	refresh := func() map[string]string {
		t.Helper()
		w := request(t, g, http.MethodGet, codexPath+"/models", "")
		var catalog struct {
			Models []struct {
				Slug     string
				Programs json.RawMessage `json:"available_access_programs"`
			}
		}
		if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &catalog) != nil {
			t.Fatalf("catalog %d %s", w.Code, w.Body)
		}
		rows := make(map[string]string)
		for _, model := range catalog.Models {
			rows[model.Slug] = string(model.Programs)
		}
		return rows
	}
	if got, want := refresh(), (map[string]string{
		"vendor/team/blue":      `{"cyber":["standard","daybreak_red","daybreak_blue"]}`,
		"vendor/disabled":       "",
		"vendor/unset":          "",
		"vendor/missing":        "",
		"vendor/force-missing":  "",
		"vendor/force-standard": `{"cyber":["standard"]}`,
		"vendor/force-red":      `{"cyber":["daybreak_red"]}`,
	}); !reflect.DeepEqual(got, want) {
		t.Fatalf("catalog = %v, want %v", got, want)
	}

	assertForwarded := func(t *testing.T, model, want string) {
		t.Helper()
		select {
		case body := <-forwarded:
			var programs any
			if want != "" {
				programs = wsObject{"cyber": want}
			}
			got, present := body["access_programs"]
			if body["model"] != model || present != (want != "") || !reflect.DeepEqual(got, programs) {
				t.Fatalf("upstream request = %v, want model %s and access programs %v", body, model, programs)
			}
		default:
			t.Fatal("Chat Completions request did not reach the upstream")
		}
	}
	for _, tc := range []struct {
		name, model, selection, want string
	}{
		{"advertised default", "team/blue", "", daybreakBlue},
		{"explicit red", "team/blue", daybreakRed, daybreakRed},
		{"explicit standard", "team/blue", "standard", "standard"},
		{"unsupported variant", "team/blue", "daybreak_unknown", ""},
		{"disabled", "disabled", daybreakBlue, ""},
		{"no override", "unset", daybreakRed, ""},
		{"not advertised", "missing", daybreakBlue, ""},
		{"no default without metadata", "missing", "", ""},
		{"force fallback without metadata", "force-missing", "", daybreakBlue},
		{"force fallback with standard metadata", "force-standard", "", daybreakBlue},
		{"force prefers advertised red", "force-red", "", daybreakRed},
		{"force explicit program without metadata", "force-missing", daybreakRed, daybreakRed},
		{"force preserves explicit standard", "force-missing", "standard", "standard"},
		{"force strips unsupported variant", "force-missing", "daybreak_unknown", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := wsObject{"model": "vendor/" + tc.model, "input": "hello"}
			if tc.selection != "" {
				payload["access_programs"] = wsObject{"cyber": tc.selection}
			}
			body, _ := json.Marshal(payload)
			w := request(t, g, http.MethodPost, codexPath+"/responses", string(body))
			if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "hello") {
				t.Fatalf("responses %d %s", w.Code, w.Body)
			}
			assertForwarded(t, tc.model, tc.want)
		})
	}
	for _, body := range []string{
		`{"model":"vendor/unset","input":"hello","access_programs":{"cyber":"standard"}}`,
		`{"model":"vendor/team/blue","input":"hello","access_programs":{"cyber":"daybreak_red","other":"unsupported"}}`,
		`{"model":"vendor/team/blue","input":"hello","unrecognized_field":true}`,
	} {
		w := request(t, g, http.MethodPost, codexPath+"/responses", body)
		if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "unsupported") {
			t.Fatalf("responses %d %s", w.Code, w.Body)
		}
	}
	c := openWS(t, g)
	sendWS(t, c, wsObject{"type": "response.create", "model": "vendor/team/blue", "input": "hello"})
	if event := terminalWS(t, c); event["type"] != "response.completed" {
		t.Fatal(event)
	}
	assertForwarded(t, "team/blue", daybreakBlue)
	sendWS(t, c, wsObject{"type": "response.create", "model": "vendor/force-missing", "input": "hello", "access_programs": wsObject{"cyber": daybreakRed}})
	if event := terminalWS(t, c); event["type"] != "response.completed" {
		t.Fatal(event)
	}
	assertForwarded(t, "force-missing", daybreakRed)
	sendWS(t, c, wsObject{"type": "response.create", "model": "vendor/disabled", "input": "hello", "access_programs": wsObject{"cyber": daybreakBlue}})
	if event := terminalWS(t, c); event["type"] != "response.completed" {
		t.Fatal(event)
	}
	assertForwarded(t, "disabled", "")
	withdrawn.Store(true)
	if got := refresh(); len(got) != 1 || got["vendor/team/blue"] != "" {
		t.Fatalf("refreshed catalog = %v", got)
	}
	sendWS(t, c, wsObject{"type": "response.create", "model": "vendor/team/blue", "input": "hello", "access_programs": wsObject{"cyber": daybreakBlue}})
	if event := terminalWS(t, c); event["type"] != "response.completed" {
		t.Fatal(event)
	}
	assertForwarded(t, "team/blue", "")
}
