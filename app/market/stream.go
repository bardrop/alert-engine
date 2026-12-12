package market

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
// reconnects on any failure and resubscribes every symbol in use.
type Stream struct {
	url         string
	apiKey      string
	onTick      func(symbol string, price float64, minute, at time.Time)
	onStatus    func(symbol, reason string)
	log         *slog.Logger
	readTimeout time.Duration // no message for this long: reconnect
	heartbeat   time.Duration // how often a heartbeat is sent

	// Twelve Data can stop answering one connection while it still sends the
	// prices of the symbols it had, so new symbols get nothing. An event it
	// does not answer in time means a new connection.
	replyTimeout     time.Duration // no reply to a subscribe for this long: reconnect
	heartbeatTimeout time.Duration // no reply to any heartbeat for this long: reconnect
	unansweredWait   time.Duration // the first wait before reconnecting after that; it doubles while it goes on

	mu      sync.Mutex
	symbols map[string]bool // every symbol in use
	pending []string        // in use, not yet sent on this connection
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
		url:              cmp.Or(url, streamURL),
		apiKey:           apiKey,
		onTick:           onTick,
		onStatus:         onStatus,
		log:              log,
		readTimeout:      20 * time.Second,
		heartbeat:        10 * time.Second,
		replyTimeout:     5 * time.Second,
		heartbeatTimeout: 30 * time.Second,
		unansweredWait:   5 * time.Second,
		symbols:          map[string]bool{},
		wake:             make(chan struct{}, 1),
	}
}

// maxUnansweredWait caps the wait before reconnecting while Twelve Data keeps
// not answering.
const maxUnansweredWait = time.Minute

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
	signal(s.wake)
}

// Unsubscribe drops symbols no rule uses any more, so the next connection
// does not subscribe them: each subscribed symbol costs a stream credit. The
// current connection keeps getting their prices until it ends. It never
// blocks and is safe from any goroutine.
func (s *Stream) Unsubscribe(symbols ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sym := range symbols {
		delete(s.symbols, sym)
	}
	s.pending = slices.DeleteFunc(s.pending, func(sym string) bool { return !s.symbols[sym] })
}

// signal wakes whoever waits on c; one wake-up is enough.
func signal(c chan<- struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

// Run keeps the stream connected until ctx ends. After a failure it waits
// 1 s, doubling to at most 5 s, and starts again at 1 s after a connection
// that delivered messages. When Twelve Data stops answering a connection, it
// waits unansweredWait, doubling to at most maxUnansweredWait, until it
// answers again.
func (s *Stream) Run(ctx context.Context) error {
	backoff := time.Second
	var unanswered time.Duration
	for {
		if err := s.waitForSymbols(ctx); err != nil {
			return nil
		}
		out, err := s.session(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if out.received {
			backoff = time.Second
		}
		if out.answered {
			unanswered = 0
		}
		wait := backoff
		if errors.Is(err, errUnanswered) {
			unanswered = min(max(2*unanswered, s.unansweredWait), maxUnansweredWait)
			wait = unanswered
		} else {
			backoff = min(backoff*2, 5*time.Second)
		}
		s.log.Warn("market stream disconnected", "err", s.redact(err), "retry_in", wait.String())
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(wait):
		}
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

// outcome is how a connection went.
type outcome struct {
	received bool // a message came
	answered bool // Twelve Data answered a subscribe or a heartbeat
}

// errUnanswered means Twelve Data stopped answering a connection's events.
var errUnanswered = errors.New("twelve data stopped answering")

// session runs one connection. A new connection subscribes every symbol in
// one message. Subscribes go one at a time: the symbols asked for while one
// waits for its reply go together in the next, which keeps client events far
// under Twelve Data's 100 a minute.
func (s *Stream) session(ctx context.Context) (out outcome, err error) {
	conn, _, err := websocket.Dial(ctx, s.url+"?apikey="+s.apiKey, nil)
	if err != nil {
		return out, err
	}
	defer func() { _ = conn.CloseNow() }()
	conn.SetReadLimit(1 << 20)

	var got atomic.Bool
	defer func() { out.received = got.Load() }()
	subscribed := make(chan struct{}, 1) // a subscribe-status came
	beat := make(chan struct{}, 1)       // a heartbeat reply came
	readErr := make(chan error, 1)
	go func() { readErr <- s.read(ctx, conn, &got, subscribed, beat) }()

	var inFlight []string // the subscribe waiting for its reply
	replyTimer := time.NewTimer(s.replyTimeout)
	replyTimer.Stop()
	defer replyTimer.Stop()
	subscribeNext := func() error {
		s.mu.Lock()
		add := s.pending
		s.pending = nil
		s.mu.Unlock()
		if len(add) == 0 {
			return nil
		}
		if err := s.send(ctx, conn, subscribe(add)); err != nil {
			return err
		}
		inFlight = add
		replyTimer.Reset(s.replyTimeout)
		return nil
	}

	s.mu.Lock()
	s.pending = slices.Sorted(maps.Keys(s.symbols))
	n := len(s.pending)
	s.mu.Unlock()
	if err := subscribeNext(); err != nil {
		return out, err
	}
	s.log.Info("market stream connected", "symbols", n)

	heartbeat := time.NewTicker(s.heartbeat)
	defer heartbeat.Stop()
	lastBeat := time.Now() // the last heartbeat reply, or the connect
	for {
		select {
		case <-ctx.Done():
			_ = conn.Close(websocket.StatusNormalClosure, "")
			return out, ctx.Err()
		case err := <-readErr:
			return out, err
		case <-subscribed:
			out.answered = true
			inFlight = nil
			replyTimer.Stop()
			if err := subscribeNext(); err != nil {
				return out, err
			}
		case <-beat:
			out.answered = true
			lastBeat = time.Now()
		case <-heartbeat.C:
			if time.Since(lastBeat) >= s.heartbeatTimeout {
				return out, fmt.Errorf("%w: no heartbeat reply for %s", errUnanswered, s.heartbeatTimeout)
			}
			if err := s.send(ctx, conn, map[string]string{"action": "heartbeat"}); err != nil {
				return out, err
			}
		case <-replyTimer.C:
			return out, fmt.Errorf("%w: no reply to subscribe %s within %s", errUnanswered, describe(inFlight), s.replyTimeout)
		case <-s.wake:
			if inFlight == nil {
				if err := subscribeNext(); err != nil {
					return out, err
				}
			}
		}
	}
}

// describe lists symbols for a log line: at most 10, then how many more.
func describe(symbols []string) string {
	const most = 10
	if len(symbols) <= most {
		return strings.Join(symbols, ",")
	}
	return fmt.Sprintf("%s and %d more", strings.Join(symbols[:most], ","), len(symbols)-most)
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
// talking). It signals subscribed on each subscribe-status and beat on each
// heartbeat reply.
func (s *Stream) read(ctx context.Context, conn *websocket.Conn, got *atomic.Bool, subscribed, beat chan<- struct{}) error {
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
			signal(subscribed)
		case "heartbeat":
			signal(beat)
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
