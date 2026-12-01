package gateway

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

type admissionTransport func(*http.Request) (*http.Response, error)

func (f admissionTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestNativeWebSocketHandshakeAdmission(t *testing.T) {
	g, err := New(Config{NativeOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	// The last two slots exercise concurrent handshakes without opening 128 clients.
	for range maxWebSocketSessions - 2 {
		g.sockets[new(http.Request)] = func() {}
	}
	started, cancelled := make(chan string, 4), make(chan string, 4)
	reject := make(chan struct{})
	g.client.Transport = admissionTransport(func(r *http.Request) (*http.Response, error) {
		id := r.URL.Query().Get("id")
		started <- id
		if id == "first" {
			select {
			case <-reject:
				return &http.Response{StatusCode: 401, Header: http.Header{"X-Upstream": {"refresh"}}, Body: io.NopCloser(strings.NewReader("login required"))}, nil
			case <-r.Context().Done():
			}
		} else if id == "" {
			return &http.Response{StatusCode: 418, Header: make(http.Header), Body: http.NoBody}, nil
		} else {
			<-r.Context().Done()
		}
		cancelled <- id
		return nil, r.Context().Err()
	})
	server := httptest.NewServer(g)
	defer server.Close()
	defer g.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	httpURL := server.URL + codexPath + "/responses"
	headers := http.Header{"Authorization": {"Bearer test"}, "Chatgpt-Account-Id": {"account"}}
	for _, tt := range []struct {
		method, header, value string
		status                int
	}{
		{http.MethodGet, "Sec-Websocket-Key", "bad-key", 400},
		{http.MethodGet, "Sec-Websocket-Version", "12", 400},
		{http.MethodGet, "Origin", "http://other.example", 403},
		{http.MethodGet, "Upgrade", "another-protocol", 426},
		{http.MethodPost, "Connection", "Upgrade", 405},
	} {
		req, err := http.NewRequestWithContext(ctx, tt.method, httpURL, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header = headers.Clone()
		req.Header.Set("Connection", "Upgrade")
		req.Header.Set("Upgrade", "websocket")
		req.Header.Set("Sec-Websocket-Key", "MDEyMzQ1Njc4OWFiY2RlZg==")
		req.Header.Set("Sec-Websocket-Version", "13")
		req.Header.Set(tt.header, tt.value)
		resp, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != tt.status {
			t.Fatalf("%s %s: got %d, want %d", tt.method, tt.header, resp.StatusCode, tt.status)
		}
	}
	select {
	case id := <-started:
		t.Fatalf("invalid request reached upstream: %q", id)
	default:
	}

	dial := func(id string) <-chan *http.Response {
		done := make(chan *http.Response, 1)
		go func() {
			ws, response, _ := websocket.Dial(ctx, strings.Replace(httpURL, "http://", "ws://", 1)+"?id="+id, &websocket.DialOptions{HTTPHeader: headers})
			if ws != nil {
				_ = ws.CloseNow()
			}
			done <- response
		}()
		return done
	}
	waitStarted := func(want string) {
		t.Helper()
		select {
		case got := <-started:
			if got != want {
				t.Fatalf("upstream started %q, want %q", got, want)
			}
		case <-ctx.Done():
			t.Fatalf("upstream did not start %q", want)
		}
	}
	waitStatus := func(done <-chan *http.Response, want int) *http.Response {
		t.Helper()
		select {
		case resp := <-done:
			if resp == nil || resp.StatusCode != want {
				t.Fatalf("expected HTTP %d, got %v", want, resp)
			}
			resp.Body.Close()
			return resp
		case <-ctx.Done():
			t.Fatalf("no response, expected HTTP %d", want)
			return nil
		}
	}

	first := dial("first")
	waitStarted("first")
	second := dial("second")
	waitStarted("second")
	waitStatus(dial("over-limit"), http.StatusServiceUnavailable)
	select {
	case id := <-started:
		t.Fatalf("unadmitted request reached upstream: %q", id)
	default:
	}

	close(reject)
	if resp := waitStatus(first, 401); resp.Header.Get("X-Upstream") != "refresh" {
		t.Fatal("native handshake error header was lost")
	}
	third := dial("after-failure")
	waitStarted("after-failure")
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
	for _, request := range []<-chan *http.Response{second, third} {
		waitStatus(request, 502)
	}
	for range 2 {
		select {
		case id := <-cancelled:
			if id != "second" && id != "after-failure" {
				t.Fatalf("unexpected cancelled attempt %q", id)
			}
		case <-ctx.Done():
			t.Fatal("shutdown did not cancel both handshakes")
		}
	}
	waitStatus(dial("after-close"), http.StatusServiceUnavailable)
	select {
	case id := <-started:
		t.Fatalf("closed gateway dialled upstream: %q", id)
	default:
	}
}
