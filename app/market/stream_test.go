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
	"sync/atomic"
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
// subscribe, per connection, and sends back what reply returns for it, what
// unsub returns for an unsubscribe and what beat returns for a heartbeat (a
// nil func: no reply). Replies go out from their own goroutine, so a held
// reply never stops it reading; unsub runs as the unsubscribe is read, so the
// slots it frees are free before the next message. prices, if set, runs
// beside each connection, like a feed that keeps sending.
type subscribeServer struct {
	reply  func(conn int, symbols string) []string
	unsub  func(conn int, symbols string) []string
	beat   func(conn int) []string
	prices func(ctx context.Context, c *websocket.Conn)

	mu     sync.Mutex
	subs   [][]string    // subscribes, per connection
	events [][]clientEvt // subscribes and unsubscribes in order, per connection
	lives  []connLife    // when each connection opened and how it closed
}

// connLife is when a connection opened and how it closed.
type connLife struct {
	opened, closed time.Time            // closed: zero while open
	code           websocket.StatusCode // the client's close code; -1: none
}

// clientEvt is a subscribe or unsubscribe the server got.
type clientEvt struct {
	action, symbols string
	at              time.Time
}

func (f *subscribeServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// The number is taken before the handshake: a client that dials one
	// connection after another gets them numbered in order.
	f.mu.Lock()
	conn := len(f.subs)
	f.subs = append(f.subs, []string{})
	f.events = append(f.events, nil)
	f.lives = append(f.lives, connLife{opened: time.Now(), code: -1})
	f.mu.Unlock()
	c, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer func() { _ = c.CloseNow() }()
	ctx := r.Context()
	if f.prices != nil {
		go f.prices(ctx, c)
	}
	for {
		_, data, err := c.Read(ctx)
		if err != nil {
			f.mu.Lock()
			f.lives[conn].closed, f.lives[conn].code = time.Now(), websocket.CloseStatus(err)
			f.mu.Unlock()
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
		if m.Action == "subscribe" || m.Action == "unsubscribe" {
			f.mu.Lock()
			f.events[conn] = append(f.events[conn], clientEvt{m.Action, m.Params.Symbols, time.Now()})
			f.mu.Unlock()
		}
		switch {
		case m.Action == "subscribe":
			f.mu.Lock()
			f.subs[conn] = append(f.subs[conn], m.Params.Symbols)
			f.mu.Unlock()
			go func(symbols string) { writeAll(ctx, c, f.reply(conn, symbols)) }(m.Params.Symbols)
		case m.Action == "unsubscribe" && f.unsub != nil:
			out := f.unsub(conn, m.Params.Symbols)
			go writeAll(ctx, c, out)
		case m.Action == "heartbeat" && f.beat != nil:
			go func() { writeAll(ctx, c, f.beat(conn)) }()
		}
	}
}

// sent returns the subscribes and unsubscribes of each connection so far, as
// "action symbols".
func (f *subscribeServer) sent() [][]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([][]string, len(f.events))
	for i, evs := range f.events {
		for _, e := range evs {
			out[i] = append(out[i], e.action+" "+e.symbols)
		}
	}
	return out
}

// life returns when each connection opened and how it closed, so far.
func (f *subscribeServer) life() []connLife {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.lives)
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
// heartbeats, while the prices of symbols it had keep coming. Those prices
// keep it only until no heartbeat has been answered for heartbeatTimeout:
// then the stream logs a warning and reconnects. The new connection
// subscribes every symbol in one message, and the new symbol gets prices.
func TestStreamReconnectsWhenASubscribeGetsNoReply(t *testing.T) {
	var stalled atomic.Bool // connection 0 answers nothing from subscribe B on
	fake := &subscribeServer{
		reply: func(conn int, symbols string) []string {
			if conn == 0 && symbols != "A" {
				stalled.Store(true)
				return nil
			}
			out := []string{subscribeOK(symbols)}
			if strings.Contains(symbols, "B") {
				out = append(out, priceEvent("B", 7))
			}
			return out
		},
		beat: func(conn int) []string {
			if conn == 0 && stalled.Load() {
				return nil
			}
			return answerHeartbeats(conn)
		},
		prices: keepSending("A"),
	}
	srv := httptest.NewServer(fake)
	var logs logBuffer
	var ticks tickCounter
	s := NewStream(wsURL(srv), "KEY", ticks.onTick, nil, slog.New(slog.NewTextHandler(&logs, nil)))
	s.replyTimeout, s.unansweredWait = 200*time.Millisecond, 50*time.Millisecond
	s.heartbeat, s.heartbeatTimeout = 20*time.Millisecond, 600*time.Millisecond
	s.Subscribe("A")
	startStream(t, srv, s)
	waitFor(t, "a price for A", func() bool { return ticks.count("A") > 0 })
	s.Subscribe("B")
	waitFor(t, "a price for B", func() bool { return ticks.count("B") > 0 })
	if g := fake.got(); len(g) < 2 || len(g[1]) == 0 || g[1][0] != "A,B" {
		t.Fatalf("subscribes per connection = %q, want the new connection to subscribe A,B in one message", g)
	}
	if l := logs.String(); !strings.Contains(l, "level=WARN") || !strings.Contains(l, "no heartbeat reply for 600ms") {
		t.Fatalf("log = %s\nwant a warning that heartbeats got no reply", l)
	}
}

// A connection that sends nothing at all, not even prices, after a subscribe
// and the heartbeat probe sent for it has stalled: the stream does not wait
// for the heartbeat check. It logs a warning that names the subscribe's
// symbols and reconnects.
func TestStreamReconnectsAtOnceWhenNothingComesAfterTheProbe(t *testing.T) {
	fake := &subscribeServer{
		reply: func(conn int, symbols string) []string {
			if conn == 0 && symbols != "A" {
				return nil // stalled
			}
			return []string{subscribeOK(symbols)}
		},
	}
	srv := httptest.NewServer(fake)
	var logs logBuffer
	var st statusLog
	s := NewStream(wsURL(srv), "KEY", nil, st.onStatus, slog.New(slog.NewTextHandler(&logs, nil)))
	s.eventGap, s.replyTimeout, s.unansweredWait = 10*time.Millisecond, 200*time.Millisecond, 50*time.Millisecond
	s.Subscribe("A")
	startStream(t, srv, s)
	waitFor(t, "A taken", func() bool { return st.is("A", true) })
	s.Subscribe("B")
	waitFor(t, "B taken", func() bool { return st.is("B", true) })
	if n := len(fake.life()); n != 2 {
		t.Fatalf("connections = %d, want 2: the silent one replaced once", n)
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

// cappedFeed takes at most limit symbols, like a Twelve Data plan's stream
// slots: it refuses the rest, and an unsubscribe frees their slots. Twelve
// Data counts slots per key; the engine holds one connection, so here each
// connection starts empty, as after the old one closed. It sends no reply to
// an unsubscribe: the stream ignores Twelve Data's unsubscribe-status.
type cappedFeed struct {
	limit int

	mu   sync.Mutex
	held map[int]map[string]bool // symbols held, per connection
}

func (c *cappedFeed) subscribe(conn int, symbols string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.held == nil {
		c.held = map[int]map[string]bool{}
	}
	if c.held[conn] == nil {
		c.held[conn] = map[string]bool{}
	}
	h := c.held[conn]
	var took, refused []string
	for _, s := range strings.Split(symbols, ",") {
		if h[s] || len(h) < c.limit {
			h[s] = true
			took = append(took, fmt.Sprintf(`{"symbol":%q}`, s))
		} else {
			refused = append(refused, fmt.Sprintf(`{"symbol":%q}`, s))
		}
	}
	status := "ok"
	switch {
	case len(took) == 0:
		status = "error"
	case len(refused) > 0:
		status = "warning"
	}
	return []string{fmt.Sprintf(`{"event":"subscribe-status","status":%q,"success":[%s],"fails":[%s]}`,
		status, strings.Join(took, ","), strings.Join(refused, ","))}
}

// setLimit changes how many symbols a connection may hold, as when Twelve
// Data drops a dead connection of the key and its slots free up.
func (c *cappedFeed) setLimit(n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.limit = n
}

func (c *cappedFeed) unsubscribe(conn int, symbols string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, s := range strings.Split(symbols, ",") {
		delete(c.held[conn], s)
	}
	return nil
}

// statusLog keeps the latest reason onStatus gave each symbol ("" = taken).
type statusLog struct {
	mu     sync.Mutex
	latest map[string]string
}

func (l *statusLog) onStatus(symbol, reason string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.latest == nil {
		l.latest = map[string]string{}
	}
	l.latest[symbol] = reason
}

func (l *statusLog) reason(symbol string) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.latest[symbol]
}

func (l *statusLog) is(symbol string, taken bool) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	reason, ok := l.latest[symbol]
	return ok && (reason == "") == taken
}

// A symbol no rule uses any more is unsubscribed on the live connection, so
// its stream credit is free at once, not only after a reconnect.
func TestStreamUnsubscribeTellsTwelveData(t *testing.T) {
	fake := &subscribeServer{reply: func(_ int, symbols string) []string { return []string{subscribeOK(symbols)} }}
	srv := httptest.NewServer(fake)
	s := NewStream(wsURL(srv), "KEY", nil, nil, slog.New(slog.DiscardHandler))
	s.eventGap = 10 * time.Millisecond
	s.Subscribe("A", "B")
	startStream(t, srv, s)
	waitFor(t, "the first subscribe", func() bool { g := fake.got(); return len(g) == 1 && len(g[0]) == 1 })
	s.Unsubscribe("A")
	waitFor(t, "an unsubscribe", func() bool { e := fake.sent(); return len(e[0]) >= 2 })
	if e := fake.sent(); len(e) != 1 || !slices.Equal(e[0], []string{"subscribe A,B", "unsubscribe A"}) {
		t.Fatalf("events per connection = %q, want [[subscribe A,B, unsubscribe A]] on one connection", e)
	}
}

// When the plan's stream credits are used up, the feed refuses symbols. Once
// an unsubscribe frees slots, the refused symbols that rules still use are
// asked for again on the same connection, without waiting for a reconnect.
func TestStreamAsksRefusedSymbolsAgainWhenSlotsFree(t *testing.T) {
	feed := &cappedFeed{limit: 2}
	fake := &subscribeServer{reply: feed.subscribe, unsub: feed.unsubscribe}
	srv := httptest.NewServer(fake)
	var st statusLog
	s := NewStream(wsURL(srv), "KEY", nil, st.onStatus, slog.New(slog.DiscardHandler))
	s.eventGap = 10 * time.Millisecond
	s.Subscribe("A", "B", "C")
	startStream(t, srv, s)
	waitFor(t, "C refused", func() bool { return st.is("C", false) })
	s.Unsubscribe("A")
	waitFor(t, "C taken", func() bool { return st.is("C", true) })
	if e := fake.sent(); len(e) != 1 || !slices.Equal(e[0], []string{"subscribe A,B,C", "unsubscribe A", "subscribe C"}) {
		t.Fatalf("events per connection = %q, want [[subscribe A,B,C, unsubscribe A, subscribe C]]", e)
	}
}

// Twelve Data takes a subscribe's symbols in order, up to the plan's limit. A
// reconnect therefore lists the symbols the last connection had first, then
// new ones, then refused ones, so a symbol that streams keeps streaming.
func TestStreamReconnectKeepsTakenSymbolsFirst(t *testing.T) {
	feed := &cappedFeed{limit: 2}
	fake := &subscribeServer{reply: feed.subscribe}
	srv := httptest.NewServer(fake)
	var st statusLog
	s := NewStream(wsURL(srv), "KEY", nil, st.onStatus, slog.New(slog.DiscardHandler))
	s.eventGap = 10 * time.Millisecond
	s.readTimeout = 500 * time.Millisecond // silent after the replies: reconnects
	s.Subscribe("C", "D")
	startStream(t, srv, s)
	waitFor(t, "C and D taken", func() bool { return st.is("C", true) && st.is("D", true) })
	s.Subscribe("A")
	waitFor(t, "a reconnect", func() bool { g := fake.got(); return len(g) >= 2 && len(g[1]) >= 1 })
	if g := fake.got(); g[1][0] != "C,D,A" {
		t.Fatalf("subscribes per connection = %q, want the reconnect to list C,D,A", g)
	}
}

// Subscribes and unsubscribes are client events, and Twelve Data takes at
// most 100 a minute: they are sent at least eventGap apart, whatever comes in.
func TestStreamSpacesItsEvents(t *testing.T) {
	fake := &subscribeServer{reply: func(_ int, symbols string) []string { return []string{subscribeOK(symbols)} }}
	srv := httptest.NewServer(fake)
	s := NewStream(wsURL(srv), "KEY", nil, nil, slog.New(slog.DiscardHandler))
	s.eventGap = 300 * time.Millisecond
	s.Subscribe("A")
	startStream(t, srv, s)
	waitFor(t, "the first subscribe", func() bool { g := fake.got(); return len(g) == 1 && len(g[0]) == 1 })
	s.Subscribe("B")
	waitFor(t, "the second subscribe", func() bool { return len(fake.got()[0]) == 2 })
	fake.mu.Lock()
	gap := fake.events[0][1].at.Sub(fake.events[0][0].at)
	fake.mu.Unlock()
	if gap < 250*time.Millisecond {
		t.Fatalf("gap between events = %v, want at least the 300ms eventGap", gap)
	}
}

// Each event counts toward Twelve Data's 100 a minute, so none goes out that
// is not needed. A symbol dropped while Twelve Data refused it, or while its
// subscribe waited for a reply that refused it, holds no slot: no
// unsubscribe. A symbol dropped and added back before its unsubscribe goes
// out keeps its slot: neither event goes out.
func TestStreamSendsNoEventItDoesNotNeed(t *testing.T) {
	release := make(chan struct{})
	feed := &cappedFeed{limit: 1}
	fake := &subscribeServer{
		reply: func(conn int, symbols string) []string { <-release; return feed.subscribe(conn, symbols) },
		unsub: feed.unsubscribe,
	}
	srv := httptest.NewServer(fake)
	var st statusLog
	s := NewStream(wsURL(srv), "KEY", nil, st.onStatus, slog.New(slog.DiscardHandler))
	s.eventGap = 500 * time.Millisecond
	s.Subscribe("A", "B")
	startStream(t, srv, s)
	waitFor(t, "the first subscribe", func() bool { g := fake.got(); return len(g) == 1 && len(g[0]) == 1 })
	s.Unsubscribe("B") // while its subscribe waits for the reply
	close(release)
	waitFor(t, "A taken and B refused", func() bool { return st.is("A", true) && st.is("B", false) })
	s.Subscribe("C")
	waitFor(t, "C refused", func() bool { return st.is("C", false) })
	s.Unsubscribe("C") // refused: it holds no slot
	s.Unsubscribe("A")
	s.Subscribe("A") // back before its unsubscribe went out
	time.Sleep(3 * s.eventGap)
	if e := fake.sent(); len(e) != 1 || !slices.Equal(e[0], []string{"subscribe A,B", "subscribe C"}) {
		t.Fatalf("events per connection = %q, want [[subscribe A,B, subscribe C]]", e)
	}
}

// A hard kill leaves a dead connection that keeps holding the key's stream
// slots. Twelve Data keeps at most 3 connections per key and closes the
// oldest when a 4th opens. So before its first connection a swept stream
// opens 2 more, and closes them with a normal close once its own is open:
// every older connection of the key is closed. A reconnect opens one.
func TestStreamSweepsOlderConnectionsAtStart(t *testing.T) {
	fake := &subscribeServer{reply: func(_ int, symbols string) []string { return []string{subscribeOK(symbols)} }}
	srv := httptest.NewServer(fake)
	s := NewStream(wsURL(srv), "KEY", nil, nil, slog.New(slog.DiscardHandler))
	s.readTimeout = 300 * time.Millisecond // silent after the reply: reconnects
	s.Sweep()
	s.Subscribe("A")
	startStream(t, srv, s)
	waitFor(t, "a reconnect", func() bool { g := fake.got(); return len(g) >= 4 && len(g[3]) >= 1 })
	if g := fake.got(); len(g[0]) != 0 || len(g[1]) != 0 || len(g[2]) == 0 || g[2][0] != "A" || g[3][0] != "A" {
		t.Fatalf("subscribes per connection = %q, want [[] [] [A] [A]]: 2 sweep connections, then one per session", g)
	}
	life := fake.life()
	for i := range 2 {
		if life[i].code != websocket.StatusNormalClosure || life[i].closed.Before(life[2].opened) {
			t.Fatalf("sweep connection %d closed at %v with %v, want a normal close after the stream's own opened at %v",
				i, life[i].closed, life[i].code, life[2].opened)
		}
	}
}

// Twelve Data frees a closed connection's slots a few seconds later, so a
// symbol refused on the first connection after a sweep is asked again on
// it, once, sweepSettle later.
func TestStreamAsksRefusedSymbolsAgainAfterASweep(t *testing.T) {
	var asked atomic.Int32
	fake := &subscribeServer{reply: func(_ int, symbols string) []string {
		if symbols == "A,B" && asked.Add(1) == 1 { // the old connection's slots are not free yet
			return []string{`{"event":"subscribe-status","status":"warning","success":[{"symbol":"A"}],"fails":[{"symbol":"B"}]}`}
		}
		return []string{subscribeOK(symbols)}
	}}
	srv := httptest.NewServer(fake)
	var st statusLog
	s := NewStream(wsURL(srv), "KEY", nil, st.onStatus, slog.New(slog.DiscardHandler))
	s.eventGap, s.sweepSettle = 10*time.Millisecond, 200*time.Millisecond
	s.Sweep()
	s.Subscribe("A", "B")
	startStream(t, srv, s)
	waitFor(t, "B refused", func() bool { return st.is("B", false) })
	waitFor(t, "B taken", func() bool { return st.is("B", true) })
	if g := fake.got(); len(g) != 3 || !slices.Equal(g[2], []string{"A,B", "B"}) {
		t.Fatalf("subscribes per connection = %q, want [[] [] [A,B B]]: B asked again on the same connection", g)
	}
}

// Twelve Data lists a symbol the connection already holds in fails when a
// subscribe names it again (measured on 2026-12-12: ZEC/USD kept streaming).
// That is no refusal: the symbol stays taken, its rules get no refused
// problem, and it is not asked for again when a slot frees.
func TestStreamKeepsATakenSymbolThatALaterReplyListsInFails(t *testing.T) {
	fake := &subscribeServer{reply: func(_ int, symbols string) []string {
		if symbols == "B" {
			return []string{`{"event":"subscribe-status","status":"warning","success":[{"symbol":"B"}],"fails":[{"symbol":"A"}]}`}
		}
		return []string{subscribeOK(symbols)}
	}}
	srv := httptest.NewServer(fake)
	var st statusLog
	var mu sync.Mutex
	refusedA := false
	s := NewStream(wsURL(srv), "KEY", nil, func(symbol, reason string) {
		st.onStatus(symbol, reason)
		if symbol == "A" && reason != "" {
			mu.Lock()
			refusedA = true
			mu.Unlock()
		}
	}, slog.New(slog.DiscardHandler))
	s.eventGap = 10 * time.Millisecond
	s.Subscribe("A")
	startStream(t, srv, s)
	waitFor(t, "A taken", func() bool { return st.is("A", true) })
	s.Subscribe("B")
	waitFor(t, "B taken", func() bool { return st.is("B", true) })
	s.Unsubscribe("B") // frees a slot: only refused symbols are asked again
	waitFor(t, "the unsubscribe", func() bool { return len(fake.sent()[0]) >= 3 })
	time.Sleep(10 * s.eventGap)
	if e := fake.sent(); len(e) != 1 || !slices.Equal(e[0], []string{"subscribe A", "subscribe B", "unsubscribe B"}) {
		t.Fatalf("events per connection = %q, want [[subscribe A, subscribe B, unsubscribe B]]: A is held, not asked again", e)
	}
	mu.Lock()
	defer mu.Unlock()
	if refusedA {
		t.Fatal("A got a refused problem, want none: the connection holds it")
	}
}

// noCredits is Twelve Data's reason for a symbol refused because the key's
// stream slots are all taken (seen 2026-12-12).
const noCredits = "Unfortunately, no credits are left to subscribe to any new symbols. " +
	"Consider unsubscribing from some instruments or upgrading to an upper-tier plan at https://twelvedata.com/pricing"

// fullKeyReply is Twelve Data's subscribe-status when it takes took and refuses
// refused because the key is full.
func fullKeyReply(took, refused []string) string {
	var ok, fails []string
	for _, s := range took {
		ok = append(ok, fmt.Sprintf(`{"symbol":%q}`, s))
	}
	for _, s := range refused {
		fails = append(fails, fmt.Sprintf(`{"symbol":%q,"message":%q}`, s, noCredits))
	}
	status := "warning"
	if len(took) == 0 {
		status = "error"
	}
	return fmt.Sprintf(`{"event":"subscribe-status","status":%q,"success":[%s],"fails":[%s]}`,
		status, strings.Join(ok, ","), strings.Join(fails, ","))
}

func answerHeartbeats(int) []string { return []string{heartbeatOK} }

// Twelve Data sometimes answers a subscribe after several seconds, even one
// of 3 symbols. A connection that answers its heartbeats is alive: past
// replyTimeout the stream sends a heartbeat as a probe and keeps waiting,
// instead of reconnecting and asking for every symbol again.
func TestStreamWaitsForASlowReplyWhileHeartbeatsAnswer(t *testing.T) {
	var probes atomic.Int32
	fake := &subscribeServer{
		reply: func(_ int, symbols string) []string {
			if symbols == "B" {
				time.Sleep(700 * time.Millisecond)
			}
			return []string{subscribeOK(symbols)}
		},
		beat: func(conn int) []string { probes.Add(1); return answerHeartbeats(conn) },
	}
	srv := httptest.NewServer(fake)
	var st statusLog
	s := NewStream(wsURL(srv), "KEY", nil, st.onStatus, slog.New(slog.DiscardHandler))
	s.eventGap, s.replyTimeout = 10*time.Millisecond, 200*time.Millisecond
	s.Subscribe("A")
	startStream(t, srv, s)
	waitFor(t, "A taken", func() bool { return st.is("A", true) })
	s.Subscribe("B")
	waitFor(t, "B taken", func() bool { return st.is("B", true) })
	if n := len(fake.got()); n != 1 {
		t.Fatalf("connections = %d, want 1: a slow reply on a live connection is waited for", n)
	}
	if probes.Load() == 0 {
		t.Fatal("no heartbeat went out while the reply was late, want a probe")
	}
}

// A subscribe that never gets a reply, on a connection that answers its
// heartbeats, is given up after maxReplyWait: the stream reconnects.
func TestStreamGivesUpOnASubscribeAfterMaxReplyWait(t *testing.T) {
	fake := &subscribeServer{
		reply: func(conn int, symbols string) []string {
			if conn == 0 && symbols == "B" {
				return nil
			}
			return []string{subscribeOK(symbols)}
		},
		beat: answerHeartbeats,
	}
	srv := httptest.NewServer(fake)
	var logs logBuffer
	var st statusLog
	s := NewStream(wsURL(srv), "KEY", nil, st.onStatus, slog.New(slog.NewTextHandler(&logs, nil)))
	s.eventGap, s.replyTimeout, s.maxReplyWait, s.unansweredWait =
		10*time.Millisecond, 100*time.Millisecond, 600*time.Millisecond, 50*time.Millisecond
	s.Subscribe("A")
	startStream(t, srv, s)
	waitFor(t, "A taken", func() bool { return st.is("A", true) })
	s.Subscribe("B")
	waitFor(t, "a reconnect", func() bool { return len(fake.life()) >= 2 })
	fake.mu.Lock()
	asked := fake.events[0][1].at
	fake.mu.Unlock()
	if waited := fake.life()[1].opened.Sub(asked); waited < 550*time.Millisecond {
		t.Fatalf("reconnected %v after the subscribe, want maxReplyWait (600ms) first", waited)
	}
	if l := logs.String(); !strings.Contains(l, "no reply to subscribe B within 600ms") {
		t.Fatalf("log = %s\nwant a warning that the subscribe for B got no reply within 600ms", l)
	}
}

// Twelve Data answers a small subscribe in a fraction of a second, but a big
// one slowly or not at all. So a subscribe or an unsubscribe names at most
// chunk symbols, most important first, and the next one goes after the reply.
func TestStreamSendsSymbolsInChunks(t *testing.T) {
	fake := &subscribeServer{
		reply: func(_ int, symbols string) []string { return []string{subscribeOK(symbols)} },
		unsub: func(int, string) []string { return nil },
	}
	srv := httptest.NewServer(fake)
	s := NewStream(wsURL(srv), "KEY", nil, nil, slog.New(slog.DiscardHandler))
	s.eventGap, s.chunk = 10*time.Millisecond, 2
	s.Subscribe("A", "B", "C", "D", "E")
	startStream(t, srv, s)
	waitFor(t, "3 subscribes", func() bool { e := fake.sent(); return len(e) == 1 && len(e[0]) >= 3 })
	s.Unsubscribe("A", "B", "C")
	waitFor(t, "2 unsubscribes", func() bool { return len(fake.sent()[0]) >= 5 })
	time.Sleep(10 * s.eventGap)
	want := []string{"subscribe A,B", "subscribe C,D", "subscribe E", "unsubscribe A,B", "unsubscribe C"}
	if e := fake.sent(); len(e) != 1 || !slices.Equal(e[0], want) {
		t.Fatalf("events per connection = %q, want [%q]", e, want)
	}
}

// A new connection asks for the symbols in the order their first rule came
// (the engine loads rules oldest first), not A to Z. Twelve Data takes a
// subscribe's symbols in order up to the plan's limit, so after a restart
// the symbols that streamed before stream again, and the ones a dead
// connection of the old process still holds cost no extra slots. Refused
// symbols are asked again in the same order.
func TestStreamAsksFirstComeFirst(t *testing.T) {
	feed := &cappedFeed{limit: 1}
	fake := &subscribeServer{reply: feed.subscribe, unsub: feed.unsubscribe}
	srv := httptest.NewServer(fake)
	var st statusLog
	s := NewStream(wsURL(srv), "KEY", nil, st.onStatus, slog.New(slog.DiscardHandler))
	s.eventGap = 10 * time.Millisecond
	for _, sym := range []string{"ZEC", "BTC", "ADA"} {
		s.Subscribe(sym)
	}
	startStream(t, srv, s)
	waitFor(t, "BTC and ADA refused", func() bool { return st.is("BTC", false) && st.is("ADA", false) })
	s.Unsubscribe("ZEC")
	waitFor(t, "BTC taken", func() bool { return st.is("BTC", true) })
	want := []string{"subscribe ZEC,BTC,ADA", "unsubscribe ZEC", "subscribe BTC,ADA"}
	if e := fake.sent(); len(e) != 1 || !slices.Equal(e[0], want) {
		t.Fatalf("events per connection = %q, want [%q]", e, want)
	}
}

// Twelve Data closes the oldest connection a moment after a 4th opens, not
// during the dial: a sweep that closed its extras right after its own dial
// left a dead connection open (seen 2026-12-12). So the extras stay open
// until sweepSettle, then close normally.
func TestStreamSweepKeepsItsExtrasOpenUntilItSettles(t *testing.T) {
	fake := &subscribeServer{
		reply: func(_ int, symbols string) []string { return []string{subscribeOK(symbols)} },
		beat:  answerHeartbeats,
	}
	srv := httptest.NewServer(fake)
	s := NewStream(wsURL(srv), "KEY", nil, nil, slog.New(slog.DiscardHandler))
	s.sweepSettle = 500 * time.Millisecond
	s.Sweep()
	s.Subscribe("A")
	startStream(t, srv, s)
	waitFor(t, "the stream's own subscribe", func() bool { g := fake.got(); return len(g) == 3 && len(g[2]) == 1 })
	time.Sleep(200 * time.Millisecond)
	for i, l := range fake.life()[:2] {
		if !l.closed.IsZero() {
			t.Fatalf("sweep connection %d closed %v after the stream's own opened, want it open for sweepSettle (500ms)",
				i, l.closed.Sub(fake.life()[2].opened))
		}
	}
	waitFor(t, "the sweep connections closed", func() bool { l := fake.life(); return !l[0].closed.IsZero() && !l[1].closed.IsZero() })
	life := fake.life()
	for i := range 2 {
		if life[i].code != websocket.StatusNormalClosure || life[i].closed.Sub(life[2].opened) < 450*time.Millisecond {
			t.Fatalf("sweep connection %d closed %v after the stream's own opened, with %v; want a normal close after sweepSettle (500ms)",
				i, life[i].closed.Sub(life[2].opened), life[i].code)
		}
	}
	if !life[2].closed.IsZero() {
		t.Fatal("the stream's own connection closed, want it open")
	}
}

// A full key refuses new symbols with "no credits are left". If another
// connection holds slots, like a dead one a hard kill left, Twelve Data closes
// the oldest when a 4th opens. So a key-full refusal opens 2 extra
// connections beside the live one, keeps them open for sweepSettle, closes
// them, and asks the refused symbols again on the live connection.
func TestStreamSweepsWhenTheKeyIsFull(t *testing.T) {
	fake := &subscribeServer{
		reply: func(_ int, symbols string) []string {
			if symbols == "A,B" {
				return []string{fullKeyReply([]string{"A"}, []string{"B"})}
			}
			return []string{subscribeOK(symbols)}
		},
		beat: answerHeartbeats,
	}
	srv := httptest.NewServer(fake)
	var logs logBuffer
	var st statusLog
	s := NewStream(wsURL(srv), "KEY", nil, st.onStatus, slog.New(slog.NewTextHandler(&logs, nil)))
	s.eventGap, s.sweepSettle = 10*time.Millisecond, 300*time.Millisecond
	s.Subscribe("A", "B")
	startStream(t, srv, s)
	waitFor(t, "B taken", func() bool { return st.is("B", true) })
	life := fake.life()
	if len(life) != 3 {
		t.Fatalf("connections = %d, want 3: the stream's own and 2 extra", len(life))
	}
	for i := 1; i <= 2; i++ {
		if life[i].code != websocket.StatusNormalClosure || life[i].closed.Sub(life[i].opened) < 250*time.Millisecond {
			t.Fatalf("extra connection %d closed %v after it opened, with %v; want a normal close after sweepSettle (300ms)",
				i, life[i].closed.Sub(life[i].opened), life[i].code)
		}
	}
	if !life[0].closed.IsZero() {
		t.Fatal("the stream's own connection closed, want it kept")
	}
	if e := fake.sent(); !slices.Equal(e[0], []string{"subscribe A,B", "subscribe B"}) {
		t.Fatalf("events per connection = %q, want B asked again on the stream's own connection", e)
	}
	if l := logs.String(); !strings.Contains(l, "level=INFO") || !strings.Contains(l, "key is full") {
		t.Fatalf("log = %s\nwant an info line that the key is full", l)
	}
}

// A sweep runs at most once every selfHealEvery, and the one at start counts:
// a key-full refusal soon after a sweep opens no more connections.
func TestStreamSweepsAtMostOnceEverySelfHealEvery(t *testing.T) {
	for _, boot := range []bool{false, true} {
		fake := &subscribeServer{
			reply: func(_ int, symbols string) []string {
				if symbols == "A,B" {
					return []string{fullKeyReply([]string{"A"}, []string{"B"})}
				}
				return []string{fullKeyReply(nil, strings.Split(symbols, ","))}
			},
			beat: answerHeartbeats,
		}
		srv := httptest.NewServer(fake)
		s := NewStream(wsURL(srv), "KEY", nil, nil, slog.New(slog.DiscardHandler))
		s.eventGap, s.sweepSettle = 10*time.Millisecond, 100*time.Millisecond
		if boot {
			s.Sweep()
		}
		s.Subscribe("A", "B")
		startStream(t, srv, s)
		own := 0
		if boot {
			own = 2
		}
		waitFor(t, "B asked again", func() bool { e := fake.sent(); return len(e) > own && len(e[own]) >= 2 })
		time.Sleep(500 * time.Millisecond)
		if n := len(fake.life()); n != 3 {
			t.Fatalf("boot sweep %v: connections = %d, want 3: one sweep, then none for selfHealEvery", boot, n)
		}
	}
}

// Slots can free outside the engine: Twelve Data drops a dead connection, or
// a sweep closes one. So every reaskEvery the refused symbols are asked
// again, one chunk first: if it takes any, the rest follow at once; if it
// takes none, the rest wait for the next round.
func TestStreamAsksRefusedSymbolsAgainOnATimer(t *testing.T) {
	feed := &cappedFeed{limit: 1}
	fake := &subscribeServer{reply: feed.subscribe}
	srv := httptest.NewServer(fake)
	var st statusLog
	s := NewStream(wsURL(srv), "KEY", nil, st.onStatus, slog.New(slog.DiscardHandler))
	s.eventGap, s.chunk, s.reaskEvery = 10*time.Millisecond, 2, 300*time.Millisecond
	s.Subscribe("A", "B", "C", "D")
	startStream(t, srv, s)
	waitFor(t, "the first re-ask", func() bool { e := fake.sent(); return len(e) > 0 && len(e[0]) >= 3 })
	time.Sleep(100 * time.Millisecond)
	if e := fake.sent()[0]; !slices.Equal(e, []string{"subscribe A,B", "subscribe C,D", "subscribe B,C"}) {
		t.Fatalf("events = %q, want one chunk asked again, and no more while it takes none", e)
	}
	feed.setLimit(10)
	waitFor(t, "D taken", func() bool { return st.is("D", true) })
	want := []string{"subscribe A,B", "subscribe C,D", "subscribe B,C", "subscribe B,C", "subscribe D"}
	if e := fake.sent()[0]; !slices.Equal(e, want) {
		t.Fatalf("events = %q, want %q: once a chunk is taken, the rest follow", e, want)
	}
	fake.mu.Lock()
	gap := fake.events[0][4].at.Sub(fake.events[0][3].at)
	fake.mu.Unlock()
	if gap > s.reaskEvery/2 {
		t.Fatalf("D was asked %v after the chunk that freed slots, want right away, not on the next round", gap)
	}
}

// Twelve Data keeps at most 3 connections per key, so sweeps never overlap:
// while one's extra connections are open or dialing, a key-full refusal
// opens no more, whatever selfHealEvery says.
func TestStreamSweepsNeverOverlap(t *testing.T) {
	fake := &subscribeServer{
		reply: func(_ int, symbols string) []string { return []string{fullKeyReply(nil, strings.Split(symbols, ","))} },
		beat:  answerHeartbeats,
	}
	srv := httptest.NewServer(fake)
	s := NewStream(wsURL(srv), "KEY", nil, nil, slog.New(slog.DiscardHandler))
	s.eventGap, s.sweepSettle, s.selfHealEvery, s.reaskEvery =
		10*time.Millisecond, 300*time.Millisecond, time.Millisecond, 30*time.Millisecond
	s.Subscribe("A")
	startStream(t, srv, s)
	waitFor(t, "2 sweeps", func() bool { return len(fake.life()) >= 5 })
	life := fake.life()[1:] // the extras; connection 0 is the stream's own
	for _, l := range life {
		open := 0
		for _, o := range life {
			if !o.opened.After(l.opened) && (o.closed.IsZero() || o.closed.After(l.opened)) {
				open++
			}
		}
		if open > 2 {
			t.Fatalf("%d extra connections open at once, want at most 2 (the stream's own makes 3)", open)
		}
	}
}

// The rules of a refused symbol say why it gets no prices. A full key has its
// own reason (Twelve Data says "no credits are left"), and both reasons say
// the symbol is asked again every minute.
func TestStreamSaysWhenTheStreamIsFull(t *testing.T) {
	fake := &subscribeServer{reply: func(_ int, symbols string) []string {
		return []string{`{"event":"subscribe-status","status":"warning","success":[{"symbol":"A"}],` +
			`"fails":[{"symbol":"B","message":"` + noCredits + `"},{"symbol":"C"}]}`}
	}}
	srv := httptest.NewServer(fake)
	var st statusLog
	s := NewStream(wsURL(srv), "KEY", nil, st.onStatus, slog.New(slog.DiscardHandler))
	s.Subscribe("A", "B", "C")
	startStream(t, srv, s)
	waitFor(t, "B and C refused", func() bool { return st.is("B", false) && st.is("C", false) })
	if r := st.reason("B"); !strings.Contains(r, "symbol limit is full") || !strings.Contains(r, "every minute") {
		t.Errorf("B: reason %q, want that the stream's symbol limit is full, asked again every minute", r)
	}
	if r := st.reason("C"); !strings.Contains(r, "refused") || strings.Contains(r, "limit is full") || !strings.Contains(r, "every minute") {
		t.Errorf("C: reason %q, want a refusal, asked again every minute", r)
	}
}
