package cmd

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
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
	rest := httptest.NewServer(http.HandlerFunc((&fakeTwelveData{}).rest))
	t.Cleanup(rest.Close)
	base := startServe(t, config{DBPath: filepath.Join(t.TempDir(), "engine.db"), RESTURL: rest.URL, LogLevel: slog.LevelError})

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
	dir := t.TempDir()
	base := startServe(t, config{
		DBPath:   filepath.Join(dir, "engine.db"),
		APIKey:   "test-key",
		RESTURL:  rest.URL,
		WSURL:    "ws" + strings.TrimPrefix(ws.URL, "http"),
		LogLevel: slog.LevelError,
	})

	// The symbol list comes from the fake, and a live rule subscribes its
	// symbol on the stream.
	waitForFile(t, filepath.Join(dir, "symbols.txt"))
	if code, body := createRule(t, base, `["EUR/USD"]`); code != http.StatusCreated {
		t.Fatalf("create = %d %s, want 201", code, body)
	}
	// A price the stream has not sent comes from GET /price.
	resp, err := http.Get(base + "/quotes?symbols=EUR/USD")
	if err != nil {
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

// TestServeChecksSymbols checks that a rule on a symbol Twelve Data does not
// list is refused, and that no rule on a market symbol gets in before the
// list is loaded.
func TestServeChecksSymbols(t *testing.T) {
	fake := &fakeTwelveData{lists: make(chan struct{})}
	rest := httptest.NewServer(http.HandlerFunc(fake.rest))
	t.Cleanup(rest.Close)
	dir := t.TempDir()
	base := startServe(t, config{DBPath: filepath.Join(dir, "engine.db"), RESTURL: rest.URL, LogLevel: slog.LevelError})

	// EVAL: symbols need no list.
	if code, body := createRule(t, base, `["EVAL:A"]`); code != http.StatusCreated {
		t.Fatalf("EVAL: rule before the list = %d %s, want 201", code, body)
	}
	if code, body := createRule(t, base, `["EUR/USD"]`); code != http.StatusServiceUnavailable {
		t.Fatalf("rule before the list = %d %s, want 503: never fail open", code, body)
	}

	close(fake.lists)
	waitForFile(t, filepath.Join(dir, "symbols.txt"))
	if code, body := createRule(t, base, `["EUR/USD"]`); code != http.StatusCreated {
		t.Fatalf("known symbol = %d %s, want 201", code, body)
	}
	code, body := createRule(t, base, `["eur/usd"]`)
	if want := `{"error":"symbols[0]: \"eur/usd\" is not a symbol; use \"EUR/USD\""}`; code != http.StatusBadRequest || body != want {
		t.Fatalf("wrong case = %d %s\nwant 400 %s", code, body, want)
	}
}

// TestServeLoadsTheSymbolCopyAtBoot checks the kill -9 case: the copy next
// to the DB is loaded before the server listens, so rules are taken at once
// even when Twelve Data does not answer.
func TestServeLoadsTheSymbolCopyAtBoot(t *testing.T) {
	fake := &fakeTwelveData{lists: make(chan struct{})} // the lists never come
	rest := httptest.NewServer(http.HandlerFunc(fake.rest))
	t.Cleanup(rest.Close)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "symbols.txt"), []byte("BTC/USD\nEUR/USD\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	base := startServe(t, config{DBPath: filepath.Join(dir, "engine.db"), RESTURL: rest.URL, LogLevel: slog.LevelError})

	if code, body := createRule(t, base, `["EUR/USD"]`); code != http.StatusCreated {
		t.Fatalf("create right after boot = %d %s, want 201", code, body)
	}
	resp, err := http.Get(base + "/symbols?q=eur")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if body, _ := io.ReadAll(resp.Body); resp.StatusCode != http.StatusOK || string(body) != `{"symbols":["EUR/USD"]}` {
		t.Fatalf("symbol search right after boot = %d %s, want EUR/USD from the copy", resp.StatusCode, body)
	}
}

// createRule posts a price rule on symbols (a JSON list) and returns the
// status and body.
func createRule(t *testing.T, base, symbols string) (int, string) {
	t.Helper()
	resp, err := http.Post(base+"/users/u1/rules", "application/json",
		strings.NewReader(`{"name":"n","symbols":`+symbols+`,"condition":{"left":{"price":{}},"op":"gt","right":{"value":2}}}`))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body)
}

// waitForFile waits until path exists: the symbol list is saved right
// after it is swapped in.
func waitForFile(t *testing.T, path string) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); ; {
		if _, err := os.Stat(path); err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s did not appear", path)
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
		// A spare connection the client dialed but never used would hold
		// Shutdown for 5 s.
		http.DefaultClient.CloseIdleConnections()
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
// Every REST path but /price is a reference list holding EUR/USD and BTC/USD.
type fakeTwelveData struct {
	lists chan struct{} // if set, the lists wait until it is closed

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
	if f.lists != nil {
		select {
		case <-f.lists:
		case <-r.Context().Done():
			return
		}
	}
	_, _ = io.WriteString(w, `{"data":[{"symbol":"EUR/USD"},{"symbol":"BTC/USD"}],"status":"ok"}`)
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

// The boot count caps the key's minute at what the budgets add up to, not
// the plan's limit: other callers of the same key (a probe, the old process's
// last calls) keep the rest, so a restart does not run into a 429.
func TestKeyLimitIsTheBudgetsSum(t *testing.T) {
	if got := keyLimit(610); got != 600 {
		t.Errorf("keyLimit(610) = %d, want 600, the budgets' sum", got)
	}
	if got := keyLimit(300); got != 300 {
		t.Errorf("keyLimit(300) = %d, want 300: a smaller plan still caps the key", got)
	}
}
