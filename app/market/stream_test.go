package market

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

type got struct {
	symbol     string
	price      float64
	minute, at time.Time
}

// fakeTwelveData accepts connections, records each first (subscribe) message,
// sends one price event on the first connection, then goes silent without
// closing: the client must notice and reconnect.
type fakeTwelveData struct {
	mu   sync.Mutex
	subs []string // first message of each connection
}

func (f *fakeTwelveData) ServeHTTP(w http.ResponseWriter, r *http.Request) {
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
	first := len(f.subs) == 1
	f.mu.Unlock()
	if first {
		_ = c.Write(r.Context(), websocket.MessageText,
			[]byte(`{"event":"subscribe-status","status":"ok","success":[{"symbol":"BTC/USD"}],"fails":[]}`))
		minute := time.Now().Add(-time.Minute).Truncate(time.Minute).Unix() // a price for the last minute
		_ = c.Write(r.Context(), websocket.MessageText,
			fmt.Appendf(nil, `{"event":"price","symbol":"BTC/USD","price":90000.5,"timestamp":%d}`, minute))
	}
	<-r.Context().Done() // silent until the client hangs up
}

func (f *fakeTwelveData) connections() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.subs...)
}

func TestStreamSubscribesDeliversAndReconnects(t *testing.T) {
	fake := &fakeTwelveData{}
	srv := httptest.NewServer(fake)
	defer srv.Close()

	ticks := make(chan got, 10)
	s := NewStream("ws"+strings.TrimPrefix(srv.URL, "http"), "KEY", func(symbol string, price float64, minute, at time.Time) {
		ticks <- got{symbol, price, minute, at}
	}, nil, slog.New(slog.DiscardHandler))
	s.readTimeout = time.Second // a silent connection is dropped after 1 s
	s.Subscribe("BTC/USD")

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()

	select {
	case g := <-ticks:
		lastMinute := time.Now().Add(-time.Minute).Truncate(time.Minute)
		if g.symbol != "BTC/USD" || g.price != 90000.5 || g.minute.After(lastMinute) || time.Since(g.at) > 5*time.Second {
			t.Fatalf("tick = %+v, want BTC/USD 90000.5 for the last minute, arrived just now", g)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no tick reached onTick")
	}

	deadline := time.Now().Add(10 * time.Second)
	for len(fake.connections()) < 2 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	conns := fake.connections()
	if len(conns) < 2 {
		t.Fatalf("connections = %d, want a reconnect after the silent one", len(conns))
	}
	for i, sub := range conns {
		if !strings.Contains(sub, `"action":"subscribe"`) || !strings.Contains(sub, "BTC/USD") {
			t.Fatalf("connection %d first message = %s, want a subscribe with BTC/USD", i, sub)
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run returned %v after cancel, want nil", err)
	}
}

// Twelve Data stamps a price event with the minute it belongs to; the event
// happened when it arrived. A stamp far after the arrival is not trusted: it
// would make every later price look late.
func TestTickMinute(t *testing.T) {
	sec := int64(1797087600)
	base := time.Unix(sec, 0).UTC()
	tests := []struct {
		name     string
		stamp    int64
		received time.Time
		want     time.Time
	}{
		{"arrives in its minute", sec, base.Add(48 * time.Second), base},
		{"arrives after its minute ended", sec, base.Add(61 * time.Second), base},
		{"local clock a bit behind", sec, base.Add(-100 * time.Millisecond), base},
		{"stamp far ahead of the arrival", sec + 600, base.Add(30 * time.Second), base},
	}
	for _, tt := range tests {
		if got := tickMinute(tt.stamp, tt.received); !got.Equal(tt.want) {
			t.Errorf("%s: got %v, want %v", tt.name, got, tt.want)
		}
	}
}

func TestRedactHidesKey(t *testing.T) {
	s := NewStream("", "SECRETKEY", nil, nil, slog.New(slog.DiscardHandler))
	if got := s.redact(&testErr{"dial wss://x/?apikey=SECRETKEY failed"}); strings.Contains(got, "SECRETKEY") {
		t.Fatalf("key leaked: %s", got)
	}
}

func TestNewStreamDefaultURL(t *testing.T) {
	if s := NewStream("", "KEY", nil, nil, slog.New(slog.DiscardHandler)); s.url != "wss://ws.twelvedata.com/v1/quotes/price" {
		t.Fatalf("url = %q, want the Twelve Data stream", s.url)
	}
}

type testErr struct{ s string }

func (e *testErr) Error() string { return e.s }

// The feed's subscribe-status says which symbols it took and which it
// refused. Each one reaches onStatus, so a refusal is shown on the rules, not
// only logged. Both messages are as Twelve Data sent them (checked
// 2026-12-12): "warning" when some failed, "error" when all did.
func TestStreamReportsSubscribeStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = c.CloseNow() }()
		if _, _, err := c.Read(r.Context()); err != nil {
			return
		}
		for _, m := range []string{
			`{"event":"subscribe-status","status":"warning","success":[{"symbol":"BTC/USD","exchange":"Binance","type":"DIGITAL_CURRENCY"},{"symbol":"AAPL","exchange":"NASDAQ","type":"COMMON_STOCK"}],"fails":[{"symbol":"NOPEXYZ123"}]}`,
			`{"event":"subscribe-status","status":"error","success":null,"fails":[{"symbol":"ZZZQQQ999"}]}`,
		} {
			_ = c.Write(r.Context(), websocket.MessageText, []byte(m))
		}
		<-r.Context().Done()
	}))
	defer srv.Close()

	type status struct{ symbol, reason string }
	statuses := make(chan status, 10)
	s := NewStream("ws"+strings.TrimPrefix(srv.URL, "http"), "KEY", nil,
		func(symbol, reason string) { statuses <- status{symbol, reason} }, slog.New(slog.DiscardHandler))
	s.Subscribe("BTC/USD", "AAPL", "NOPEXYZ123", "ZZZQQQ999")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = s.Run(ctx) }()

	got := map[string]string{}
	for len(got) < 4 {
		select {
		case st := <-statuses:
			got[st.symbol] = st.reason
		case <-time.After(5 * time.Second):
			t.Fatalf("statuses = %q, want all 4 symbols", got)
		}
	}
	if got["BTC/USD"] != "" || got["AAPL"] != "" {
		t.Errorf("taken symbols have reasons %q and %q, want none", got["BTC/USD"], got["AAPL"])
	}
	for _, symbol := range []string{"NOPEXYZ123", "ZZZQQQ999"} {
		if !strings.Contains(got[symbol], "refused") {
			t.Errorf("%s: reason %q, want a refusal", symbol, got[symbol])
		}
	}
}

// subscribeServer is a fake price stream. It records the "symbols" of every
// subscribe, per connection, and sends back what reply returns for it, and
// what beat returns for a heartbeat (nil beat: no reply). Replies go out from
// their own goroutine, so a held reply never stops it reading. prices, if
// set, runs beside each connection, like a feed that keeps sending.
type subscribeServer struct {
	reply  func(conn int, symbols string) []string
	beat   func(conn int) []string
	prices func(ctx context.Context, c *websocket.Conn)

	mu   sync.Mutex
	subs [][]string
}

func (f *subscribeServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	c, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer func() { _ = c.CloseNow() }()
	ctx := r.Context()
	f.mu.Lock()
	conn := len(f.subs)
	f.subs = append(f.subs, []string{})
	f.mu.Unlock()
	if f.prices != nil {
		go f.prices(ctx, c)
	}
	for {
		_, data, err := c.Read(ctx)
		if err != nil {
			return
		}
		var m struct {
			Action string `json:"action"`
			Params struct {
				Symbols string `json:"symbols"`
			} `json:"params"`
		}
		if json.Unmarshal(data, &m) != nil {
			continue
		}
		switch {
		case m.Action == "subscribe":
			f.mu.Lock()
			f.subs[conn] = append(f.subs[conn], m.Params.Symbols)
			f.mu.Unlock()
			go func(symbols string) { writeAll(ctx, c, f.reply(conn, symbols)) }(m.Params.Symbols)
		case m.Action == "heartbeat" && f.beat != nil:
			go func() { writeAll(ctx, c, f.beat(conn)) }()
		}
	}
}

// got returns the subscribes of each connection so far.
func (f *subscribeServer) got() [][]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([][]string, len(f.subs))
	for i, s := range f.subs {
		out[i] = slices.Clone(s)
	}
	return out
}

func writeAll(ctx context.Context, c *websocket.Conn, msgs []string) {
	for _, m := range msgs {
		if c.Write(ctx, websocket.MessageText, []byte(m)) != nil {
			return
		}
	}
}

// subscribeOK is Twelve Data's reply when it takes every symbol.
func subscribeOK(symbols string) string {
	var ok []string
	for _, s := range strings.Split(symbols, ",") {
		ok = append(ok, fmt.Sprintf(`{"symbol":%q}`, s))
	}
	return `{"event":"subscribe-status","status":"ok","success":[` + strings.Join(ok, ",") + `],"fails":null}`
}

const heartbeatOK = `{"event":"heartbeat","status":"ok"}`

func priceEvent(symbol string, price float64) string {
	return fmt.Sprintf(`{"event":"price","symbol":%q,"price":%v,"timestamp":%d}`, symbol, price, time.Now().Unix())
}

// keepSending sends a price for symbol every 20 ms until the connection ends:
// a stalled connection still delivers the symbols it had.
func keepSending(symbol string) func(ctx context.Context, c *websocket.Conn) {
	return func(ctx context.Context, c *websocket.Conn) {
		for ctx.Err() == nil {
			if c.Write(ctx, websocket.MessageText, []byte(priceEvent(symbol, 1))) != nil {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}

// logBuffer collects log output from any goroutine.
type logBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// tickCounter counts the prices each symbol got.
type tickCounter struct {
	mu sync.Mutex
	n  map[string]int
}

func (c *tickCounter) onTick(symbol string, _ float64, _, _ time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.n == nil {
		c.n = map[string]int{}
	}
	c.n[symbol]++
}

func (c *tickCounter) count(symbol string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n[symbol]
}

// waitFor fails the test unless ok becomes true within 5 s.
func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// startStream runs s on a server until the test ends.
func startStream(t *testing.T, srv *httptest.Server, s *Stream) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = s.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done; srv.Close() })
}

func wsURL(srv *httptest.Server) string { return "ws" + strings.TrimPrefix(srv.URL, "http") }

// One subscribe is in flight at a time. Symbols asked for meanwhile go
// together in one message once the reply comes, which keeps client events
// far under Twelve Data's 100 a minute.
func TestStreamSendsOneSubscribeAtATime(t *testing.T) {
	release := make(chan struct{})
	fake := &subscribeServer{reply: func(_ int, symbols string) []string {
		if symbols == "A" {
			<-release
		}
		return []string{subscribeOK(symbols)}
	}}
	srv := httptest.NewServer(fake)
	s := NewStream(wsURL(srv), "KEY", nil, nil, slog.New(slog.DiscardHandler))
	s.Subscribe("A")
	startStream(t, srv, s)
	waitFor(t, "the first subscribe", func() bool { g := fake.got(); return len(g) == 1 && len(g[0]) == 1 })
	s.Subscribe("B")
	s.Subscribe("C")
	time.Sleep(300 * time.Millisecond) // time to send them, if the client did not wait
	early := fake.got()[0]
	close(release)
	if len(early) != 1 {
		t.Fatalf("subscribes before the first reply = %q, want only [A]", early)
	}
	waitFor(t, "the next subscribe", func() bool { return len(fake.got()[0]) == 2 })
	if g := fake.got()[0]; g[1] != "B,C" {
		t.Fatalf("subscribes = %q, want [A B,C]: symbols asked for meanwhile go in one message", g)
	}
}

// Twelve Data can stop answering one connection: no reply to subscribes or
// heartbeats, while the prices of symbols it had keep coming. A subscribe
// without a reply within replyTimeout logs a warning that names its symbols
// and reconnects. The new connection subscribes every symbol in one message,
// and the new symbol gets prices.
func TestStreamReconnectsWhenASubscribeGetsNoReply(t *testing.T) {
	fake := &subscribeServer{
		reply: func(conn int, symbols string) []string {
			if conn == 0 && symbols != "A" {
				return nil // stalled
			}
			out := []string{subscribeOK(symbols)}
			if strings.Contains(symbols, "B") {
				out = append(out, priceEvent("B", 7))
			}
			return out
		},
		prices: keepSending("A"),
	}
	srv := httptest.NewServer(fake)
	var logs logBuffer
	var ticks tickCounter
	s := NewStream(wsURL(srv), "KEY", ticks.onTick, nil, slog.New(slog.NewTextHandler(&logs, nil)))
	s.replyTimeout, s.unansweredWait = 200*time.Millisecond, 50*time.Millisecond
	s.Subscribe("A")
	startStream(t, srv, s)
	waitFor(t, "a price for A", func() bool { return ticks.count("A") > 0 })
	s.Subscribe("B")
	waitFor(t, "a price for B", func() bool { return ticks.count("B") > 0 })
	if g := fake.got(); len(g) < 2 || len(g[1]) == 0 || g[1][0] != "A,B" {
		t.Fatalf("subscribes per connection = %q, want the new connection to subscribe A,B in one message", g)
	}
	if l := logs.String(); !strings.Contains(l, "level=WARN") || !strings.Contains(l, "no reply to subscribe B within 200ms") {
		t.Fatalf("log = %s\nwant a warning that the subscribe for B got no reply", l)
	}
}

// A connection whose heartbeats get no reply is dead even while prices still
// come, so the stream reconnects before a new symbol needs it. A connection
// that answers its heartbeats is kept.
func TestStreamReconnectsWhenHeartbeatsGetNoReply(t *testing.T) {
	for _, answers := range []bool{false, true} {
		fake := &subscribeServer{
			reply:  func(_ int, symbols string) []string { return []string{subscribeOK(symbols)} },
			prices: keepSending("A"),
		}
		if answers {
			fake.beat = func(int) []string { return []string{heartbeatOK} }
		}
		srv := httptest.NewServer(fake)
		var logs logBuffer
		s := NewStream(wsURL(srv), "KEY", nil, nil, slog.New(slog.NewTextHandler(&logs, nil)))
		s.heartbeat, s.heartbeatTimeout, s.unansweredWait = 20*time.Millisecond, 200*time.Millisecond, 50*time.Millisecond
		s.Subscribe("A")
		startStream(t, srv, s)
		if answers {
			time.Sleep(600 * time.Millisecond)
			if n := len(fake.got()); n != 1 {
				t.Fatalf("heartbeats answered: connections = %d, want 1\nlog = %s", n, logs.String())
			}
			continue
		}
		waitFor(t, "a reconnect", func() bool { return len(fake.got()) >= 2 })
		if l := logs.String(); !strings.Contains(l, "level=WARN") || !strings.Contains(l, "no heartbeat reply for 200ms") {
			t.Fatalf("log = %s\nwant a warning that heartbeats got no reply", l)
		}
	}
}

// A symbol no rule uses any more is not subscribed on the next connection,
// so it stops costing a stream credit.
func TestStreamUnsubscribeDropsSymbolsOnReconnect(t *testing.T) {
	fake := &subscribeServer{reply: func(_ int, symbols string) []string { return []string{subscribeOK(symbols)} }}
	srv := httptest.NewServer(fake)
	s := NewStream(wsURL(srv), "KEY", nil, nil, slog.New(slog.DiscardHandler))
	s.readTimeout = 300 * time.Millisecond // silent after the reply: reconnects
	s.Subscribe("A", "B")
	startStream(t, srv, s)
	waitFor(t, "the first subscribe", func() bool { g := fake.got(); return len(g) == 1 && len(g[0]) == 1 })
	s.Unsubscribe("A")
	waitFor(t, "a reconnect", func() bool { g := fake.got(); return len(g) >= 2 && len(g[1]) >= 1 })
	if g := fake.got(); g[0][0] != "A,B" || g[1][0] != "B" {
		t.Fatalf("subscribes per connection = %q, want [[A,B] [B]]", g)
	}
}
