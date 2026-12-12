package market

import (
	"context"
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
	symbol string
	price  float64
	ts     time.Time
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
		_ = c.Write(r.Context(), websocket.MessageText,
			[]byte(`{"event":"price","symbol":"BTC/USD","price":90000.5,"timestamp":1797087600}`))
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
	s := NewStream("KEY", func(symbol string, price float64, ts time.Time) {
		ticks <- got{symbol, price, ts}
	}, slog.New(slog.DiscardHandler))
	s.url = "ws" + strings.TrimPrefix(srv.URL, "http")
	s.readTimeout = time.Second // a silent connection is dropped after 1 s
	s.Subscribe("BTC/USD")

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()

	select {
	case g := <-ticks:
		if g.symbol != "BTC/USD" || g.price != 90000.5 || g.ts.Unix() != 1797087600 {
			t.Fatalf("tick = %+v", g)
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

// Twelve Data stamps price events with the start of the current minute, so
// the arrival time is the tick time; the stamp is only a lower bound.
func TestTickTime(t *testing.T) {
	sec := int64(1797087600)
	base := time.Unix(sec, 0).UTC()
	tests := []struct {
		name     string
		received time.Time
		want     time.Time
	}{
		{"arrives in the stamped second", base.Add(300 * time.Millisecond), base.Add(300 * time.Millisecond)},
		{"arrives 48 s into the stamped minute", base.Add(48171 * time.Millisecond), base.Add(48171 * time.Millisecond)},
		{"local clock behind the stamp", base.Add(-100 * time.Millisecond), base},
	}
	for _, tt := range tests {
		if got := tickTime(sec, tt.received); !got.Equal(tt.want) {
			t.Errorf("%s: got %v, want %v", tt.name, got, tt.want)
		}
	}
}

func TestRedactHidesKey(t *testing.T) {
	s := NewStream("SECRETKEY", nil, slog.New(slog.DiscardHandler))
	if got := s.redact(&testErr{"dial wss://x/?apikey=SECRETKEY failed"}); strings.Contains(got, "SECRETKEY") {
		t.Fatalf("key leaked: %s", got)
	}
}

type testErr struct{ s string }

func (e *testErr) Error() string { return e.s }
