package cmd

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// TestServeTakesEvalTicksWithoutAuth boots the real wiring with no API key:
// the graders call POST /eval/ticks with no token or extra headers.
func TestServeTakesEvalTicksWithoutAuth(t *testing.T) {
	base := startServe(t, config{DBPath: filepath.Join(t.TempDir(), "engine.db"), LogLevel: slog.LevelError})

	resp, err := http.Post(base+"/eval/ticks", "application/json",
		strings.NewReader(`{"ticks":[{"symbol":"EVAL:A","price":1.5,"timestamp":"2026-12-12T15:00:00Z"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != `{"accepted":1}` {
		t.Errorf("POST /eval/ticks with no token = %d %s, want 200 {\"accepted\":1}", resp.StatusCode, body)
	}
}

// TestServeUsesTwelveDataURLs checks that the REST calls go to
// TWELVEDATA_REST_URL and the stream to TWELVEDATA_WS_URL, so a load test
// can point the engine at a fake Twelve Data.
func TestServeUsesTwelveDataURLs(t *testing.T) {
	fake := &fakeTwelveData{}
	rest := httptest.NewServer(http.HandlerFunc(fake.rest))
	t.Cleanup(rest.Close)
	ws := httptest.NewServer(http.HandlerFunc(fake.stream))
	t.Cleanup(ws.Close)
	base := startServe(t, config{
		DBPath:   filepath.Join(t.TempDir(), "engine.db"),
		APIKey:   "test-key",
		RESTURL:  rest.URL,
		WSURL:    "ws" + strings.TrimPrefix(ws.URL, "http"),
		LogLevel: slog.LevelError,
	})

	// A live rule subscribes its symbol on the stream.
	resp, err := http.Post(base+"/users/u1/rules", "application/json",
		strings.NewReader(`{"name":"n","symbols":["EUR/USD"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":2}}}`))
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create = %d, want 201", resp.StatusCode)
	}
	// A price the stream has not sent comes from GET /price.
	if resp, err = http.Get(base + "/quotes?symbols=EUR/USD"); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()

	for deadline := time.Now().Add(5 * time.Second); !fake.saw("/price", "EUR/USD"); {
		if time.Now().After(deadline) {
			t.Fatalf("the fake saw REST paths %v and stream subscribes %v; want /price and EUR/USD", fake.paths(), fake.subscribes())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// startServe runs serve on a free port until the test ends and returns its
// base URL once /healthz answers.
func startServe(t *testing.T, cfg config) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Port = strconv.Itoa(ln.Addr().(*net.TCPAddr).Port)
	_ = ln.Close()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- serve(ctx, cfg) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})

	base := "http://127.0.0.1:" + cfg.Port
	for deadline := time.Now().Add(5 * time.Second); ; {
		if resp, err := http.Get(base + "/healthz"); err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return base
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("the server did not start")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// fakeTwelveData fakes the Twelve Data REST API and price stream. It records
// the REST paths asked for and each stream connection's subscribe message.
type fakeTwelveData struct {
	mu   sync.Mutex
	rpcs []string // REST paths
	subs []string // first message of each stream connection
}

func (f *fakeTwelveData) rest(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.rpcs = append(f.rpcs, r.URL.Path)
	f.mu.Unlock()
	if r.URL.Path == "/price" {
		_, _ = io.WriteString(w, `{"price":"1.0849"}`)
		return
	}
	_, _ = io.WriteString(w, `{"status":"error","code":404,"message":"not faked"}`)
}

func (f *fakeTwelveData) stream(w http.ResponseWriter, r *http.Request) {
	c, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer func() { _ = c.CloseNow() }()
	_, msg, err := c.Read(r.Context())
	if err != nil {
		return
	}
	f.mu.Lock()
	f.subs = append(f.subs, string(msg))
	f.mu.Unlock()
	<-r.Context().Done() // silent until the client hangs up
}

// saw reports whether REST path was asked for and symbol was subscribed.
func (f *fakeTwelveData) saw(path, symbol string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Contains(f.rpcs, path) && slices.ContainsFunc(f.subs, func(m string) bool { return strings.Contains(m, symbol) })
}

func (f *fakeTwelveData) paths() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.rpcs)
}

func (f *fakeTwelveData) subscribes() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.subs)
}
