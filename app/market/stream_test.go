package market

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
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
