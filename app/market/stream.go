package market

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

const streamURL = "wss://ws.twelvedata.com/v1/quotes/price"

// Stream is the Twelve Data price WebSocket. It keeps one connection open,
// reconnects on any failure and resubscribes every symbol it was asked for.
type Stream struct {
	url         string
	apiKey      string
	onTick      func(symbol string, price float64, minute, at time.Time)
	onStatus    func(symbol, reason string)
	log         *slog.Logger
	readTimeout time.Duration // no message for this long: reconnect
	heartbeat   time.Duration

	mu      sync.Mutex
	symbols map[string]bool // every symbol asked for
	pending []string        // asked for, not yet sent on this connection
	wake    chan struct{}   // pending has symbols
}

// NewStream returns a Stream on url that calls onTick for every price event,
// with the minute the price belongs to and the time it arrived, and onStatus
// for every symbol the feed takes (reason "") or refuses. url "" means
// wss://ws.twelvedata.com/v1/quotes/price. A nil func is skipped.
func NewStream(url, apiKey string, onTick func(symbol string, price float64, minute, at time.Time),
	onStatus func(symbol, reason string), log *slog.Logger) *Stream {
	if onTick == nil {
		onTick = func(string, float64, time.Time, time.Time) {}
	}
	if onStatus == nil {
		onStatus = func(string, string) {}
	}
	return &Stream{
		url:         cmp.Or(url, streamURL),
		apiKey:      apiKey,
		onTick:      onTick,
		onStatus:    onStatus,
		log:         log,
		readTimeout: 20 * time.Second,
		heartbeat:   10 * time.Second,
		symbols:     map[string]bool{},
		wake:        make(chan struct{}, 1),
	}
}

// Subscribe adds symbols. It never blocks and is safe from any goroutine;
// symbols already added are skipped.
func (s *Stream) Subscribe(symbols ...string) {
	s.mu.Lock()
	for _, sym := range symbols {
		if !s.symbols[sym] {
			s.symbols[sym] = true
			s.pending = append(s.pending, sym)
		}
	}
	s.mu.Unlock()
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// Run keeps the stream connected until ctx ends. Backoff between attempts
// is 1 s, doubling to at most 5 s, and resets after a connection that
// delivered messages.
func (s *Stream) Run(ctx context.Context) error {
	backoff := time.Second
	for {
		if err := s.waitForSymbols(ctx); err != nil {
			return nil
		}
		received, err := s.session(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if received {
			backoff = time.Second
		}
		s.log.Warn("market stream disconnected", "err", s.redact(err), "retry_in", backoff.String())
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 5*time.Second)
	}
}

func (s *Stream) waitForSymbols(ctx context.Context) error {
	for {
		s.mu.Lock()
		n := len(s.symbols)
		s.mu.Unlock()
		if n > 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.wake:
		}
	}
}

// session runs one connection. received reports whether any message came.
func (s *Stream) session(ctx context.Context) (received bool, err error) {
	conn, _, err := websocket.Dial(ctx, s.url+"?apikey="+s.apiKey, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = conn.CloseNow() }()
	conn.SetReadLimit(1 << 20)

	s.mu.Lock()
	all := slices.Sorted(maps.Keys(s.symbols))
	s.pending = nil
	s.mu.Unlock()
	if err := s.send(ctx, conn, subscribe(all)); err != nil {
		return false, err
	}
	s.log.Info("market stream connected", "symbols", len(all))

	readErr := make(chan error, 1)
	var got atomic.Bool
	go func() { readErr <- s.read(ctx, conn, &got) }()

	heartbeat := time.NewTicker(s.heartbeat)
	defer heartbeat.Stop()
	for {
		select {
		case <-ctx.Done():
			_ = conn.Close(websocket.StatusNormalClosure, "")
			return got.Load(), ctx.Err()
		case err := <-readErr:
			return got.Load(), err
		case <-heartbeat.C:
			if err := s.send(ctx, conn, map[string]string{"action": "heartbeat"}); err != nil {
				return got.Load(), err
			}
		case <-s.wake:
			s.mu.Lock()
			add := s.pending
			s.pending = nil
			s.mu.Unlock()
			if len(add) > 0 {
				if err := s.send(ctx, conn, subscribe(add)); err != nil {
					return got.Load(), err
				}
			}
		}
	}
}

func subscribe(symbols []string) any {
	return map[string]any{"action": "subscribe", "params": map[string]string{"symbols": strings.Join(symbols, ",")}}
}

func (s *Stream) send(ctx context.Context, conn *websocket.Conn, msg any) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return conn.Write(wctx, websocket.MessageText, data)
}

type message struct {
	Event     string  `json:"event"`
	Symbol    string  `json:"symbol"`
	Price     float64 `json:"price"`
	Timestamp int64   `json:"timestamp"` // unix seconds: the minute the price belongs to
	Status    string  `json:"status"`
	Success   []struct {
		Symbol string `json:"symbol"`
	} `json:"success"`
	Fails []struct {
		Symbol string `json:"symbol"`
	} `json:"fails"`
	Messages any `json:"messages"`
}

// refused is the reason given for a symbol the feed refused. Twelve Data
// names the symbol only, without a cause.
const refused = "Twelve Data's price stream refused this symbol, so its rules get no live prices; " +
	"it is asked again whenever the stream reconnects"


// read delivers messages until a read fails or none arrives within
// readTimeout (a silent connection is a dead one; heartbeats keep a live one
// talking).
func (s *Stream) read(ctx context.Context, conn *websocket.Conn, got *atomic.Bool) error {
	for {
		rctx, cancel := context.WithTimeout(ctx, s.readTimeout)
		_, data, err := conn.Read(rctx)
		cancel()
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				return errors.New("no message for " + s.readTimeout.String())
			}
			return err
		}
		received := time.Now()
		got.Store(true)
		var m message
		if err := json.Unmarshal(data, &m); err != nil {
			s.log.Warn("market stream: bad message", "err", err)
			continue
		}
		switch m.Event {
		case "price":
			if m.Symbol != "" && m.Timestamp > 0 {
				s.log.Debug("tick", "symbol", m.Symbol, "price", m.Price)
				s.onTick(m.Symbol, m.Price, tickMinute(m.Timestamp, received), received.UTC())
			}
		case "subscribe-status":
			for _, ok := range m.Success {
				s.onStatus(ok.Symbol, "")
			}
			for _, f := range m.Fails {
				s.onStatus(f.Symbol, refused)
			}
			if len(m.Fails) > 0 || m.Status != "ok" {
				s.log.Warn("market stream: subscribe failed", "status", m.Status, "fails", m.Fails, "messages", m.Messages)
			}
		}
	}
}

// tickMinute is the minute a price event belongs to. Twelve Data stamps each
// event with it; the event happened when it arrived. A stamp more than a
// minute after the arrival is not trusted, as it would make every later
// price look late: the arrival minute is used.
func tickMinute(stamp int64, received time.Time) time.Time {
	m := time.Unix(stamp, 0).UTC()
	if m.Sub(received) > time.Minute {
		return received.UTC().Truncate(time.Minute)
	}
	return m
}

// redact removes the API key from an error (a dial error carries the URL).
func (s *Stream) redact(err error) string {
	if err == nil {
		return ""
	}
	return strings.ReplaceAll(err.Error(), s.apiKey, "***")
}
