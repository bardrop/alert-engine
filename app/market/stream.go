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
	eventGap    time.Duration // the least time between subscribes and unsubscribes: Twelve Data takes at most 100 client events a minute

	// Twelve Data can stop answering one connection while it still sends the
	// prices of the symbols it had, so new symbols get nothing. It can also
	// answer late while busy, as in a mass delete. A connection that answers
	// neither a subscribe nor a heartbeat in time is replaced.
	replyTimeout     time.Duration // no reply to a subscribe for this long: probe with a heartbeat; no reply to that and no message at all since: reconnect
	maxReplyWait     time.Duration // no reply to a subscribe for this long: reconnect
	heartbeatTimeout time.Duration // no reply to any heartbeat for this long: reconnect, even while prices come
	unansweredWait   time.Duration // the first wait before reconnecting after that; it doubles while it goes on

	chunk      int           // the most symbols one subscribe or unsubscribe names
	reaskEvery time.Duration // how often the refused symbols are asked again

	sweep         bool          // the first connection closes every older one of the key: see session
	sweepSettle   time.Duration // after a sweep, the refused symbols are asked again this much later
	selfHealEvery time.Duration // the least time between two sweeps
	lastSweep     time.Time     // when the last sweep began; only Run's goroutine uses it

	// Each symbol Twelve Data takes holds one of the plan's stream slots; it
	// refuses symbols past the plan's limit.
	mu       sync.Mutex
	symbols  map[string]int  // every symbol in use, with its arrival number: see order
	arrivals int             // the last arrival number given
	pending  []string        // in use, not yet asked for on this connection
	drops    []string        // no longer in use, not yet unsubscribed on this connection
	taken    map[string]bool // taken by Twelve Data on this connection
	rejected map[string]bool // in use, refused by Twelve Data on this connection
	lastTook int             // how many symbols the last subscribe-status took
	wake     chan struct{}   // pending or drops has symbols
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
		eventGap:         time.Second,
		replyTimeout:     5 * time.Second,
		maxReplyWait:     time.Minute,
		heartbeatTimeout: 30 * time.Second,
		unansweredWait:   5 * time.Second,
		chunk:            subscribeChunk,
		reaskEvery:       time.Minute,
		sweepSettle:      5 * time.Second,
		selfHealEvery:    5 * time.Minute,
		symbols:          map[string]int{},
		taken:            map[string]bool{},
		rejected:         map[string]bool{},
		wake:             make(chan struct{}, 1),
	}
}

// maxUnansweredWait caps the wait before reconnecting while Twelve Data keeps
// not answering.
const maxUnansweredWait = time.Minute

// subscribeChunk is the most symbols one subscribe or unsubscribe names.
// Twelve Data answers a small subscribe in a fraction of a second, but a big
// one slowly or never (600 symbols: no reply within 10 s, measured).
const subscribeChunk = 100

// Subscribe adds symbols. It never blocks and is safe from any goroutine;
// symbols already added are skipped. Each new one gets the next arrival
// number: symbols are asked for first come, first asked (see order).
func (s *Stream) Subscribe(symbols ...string) {
	s.mu.Lock()
	for _, sym := range symbols {
		if s.symbols[sym] > 0 {
			continue
		}
		s.arrivals++
		s.symbols[sym] = s.arrivals
		if i := slices.Index(s.drops, sym); i >= 0 {
			s.drops = slices.Delete(s.drops, i, i+1) // not unsubscribed yet: still held
		} else {
			s.pending = append(s.pending, sym)
		}
	}
	s.mu.Unlock()
	signal(s.wake)
}

// Unsubscribe drops symbols no rule uses any more. The live connection
// unsubscribes them, which frees their stream slots, and then asks again for
// the symbols Twelve Data refused. It never blocks and is safe from any
// goroutine.
func (s *Stream) Unsubscribe(symbols ...string) {
	s.mu.Lock()
	for _, sym := range symbols {
		if s.symbols[sym] == 0 {
			continue
		}
		delete(s.symbols, sym)
		switch i := slices.Index(s.pending, sym); {
		case i >= 0:
			s.pending = slices.Delete(s.pending, i, i+1) // never asked for
		case s.rejected[sym]:
			delete(s.rejected, sym) // never held
		default:
			s.drops = append(s.drops, sym) // held, or its subscribe waits for a reply
		}
	}
	s.mu.Unlock()
	signal(s.wake)
}

// Sweep makes the first connection close every older connection of the key,
// such as a dead one a hard kill left: see session. Call it once, before Run,
// in a new process. Later sweeps start on their own when the key is full.
func (s *Stream) Sweep() { s.sweep = true }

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
	sweep := s.sweep
	for {
		if err := s.waitForSymbols(ctx); err != nil {
			return nil
		}
		out, err := s.session(ctx, sweep)
		if out.connected {
			sweep = false
		}
		if ctx.Err() != nil {
			return nil
		}
		if !out.last.IsZero() {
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
		// How long the connection was silent tells a dead one from one that
		// still sent prices but stopped answering.
		attrs := []any{"err", s.redact(err), "retry_in", wait.String()}
		if !out.last.IsZero() {
			attrs = append(attrs, "last_message_ago", time.Since(out.last).Round(time.Millisecond).String())
		}
		s.log.Warn("market stream disconnected", attrs...)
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
	connected bool      // the connection opened
	last      time.Time // when the last message came; zero: none
	answered  bool      // Twelve Data answered a subscribe or a heartbeat
}

// errUnanswered means Twelve Data stopped answering a connection's events.
var errUnanswered = errors.New("twelve data stopped answering")

// handOver adds up the time a connection's reader spends handing prices to
// onTick. That can wait: the engine's queue blocks while it is full, as in a
// mass delete. Replies sit unread meanwhile, so that time is not Twelve
// Data's silence, and the reply and heartbeat checks leave it out.
type handOver struct {
	mu    sync.Mutex
	total time.Duration
	since time.Time // when the hand-over going on began; zero: none
}

func (h *handOver) start() {
	h.mu.Lock()
	h.since = time.Now()
	h.mu.Unlock()
}

func (h *handOver) end() {
	h.mu.Lock()
	h.total += time.Since(h.since)
	h.since = time.Time{}
	h.mu.Unlock()
}

// spent is the time spent handing over so far, the one going on included.
func (h *handOver) spent() time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.since.IsZero() {
		return h.total
	}
	return h.total + time.Since(h.since)
}

// session runs one connection. A new connection subscribes every symbol in
// use (see order). It sends one event at a time, at least eventGap apart,
// each naming at most chunk symbols: first unsubscribes of the symbols no
// rule uses any more, then subscribes, each of which waits for its reply.
// Symbols that come up meanwhile go together in the next event.
//
// Twelve Data sometimes answers a subscribe late. Past replyTimeout the
// session sends a heartbeat as a probe, and waits for the reply up to
// maxReplyWait while the connection shows it is alive: it answers the probe,
// or its prices still come (Twelve Data reads a client's events in order, so
// while it is busy the probe waits behind the subscribe). A connection that
// sends nothing at all within replyTimeout of the probe has stalled, and the
// session ends. So does one that answers no heartbeat for heartbeatTimeout,
// even while its prices come.
//
// A hard kill leaves a dead connection that Twelve Data keeps for half an
// hour or more, holding stream slots. Twelve Data keeps at most 3 connections
// per key and closes the oldest a moment after a 4th opens. So with sweep the
// session opens sweepExtras connections before its own, and keeps them open
// for sweepSettle: every older connection of the key is closed by then. Then
// it closes them and asks for the refused symbols again. A refusal for a full
// key later on ("no credits are left") starts such a sweep beside the live
// connection, at most once every selfHealEvery: slots another connection
// holds are freed whenever it happens, not only at start. And every
// reaskEvery, the refused symbols are asked again, in case slots freed.
func (s *Stream) session(ctx context.Context, sweep bool) (out outcome, err error) {
	var extras []*websocket.Conn // a sweep's connections, open until it settles
	defer func() { closeAll(extras) }()
	if sweep {
		s.lastSweep = time.Now()
		extras = s.dialExtras(ctx)
	}
	conn, _, err := websocket.Dial(ctx, s.url+"?apikey="+s.apiKey, nil)
	if err != nil {
		return out, err
	}
	out.connected = true
	defer func() { _ = conn.CloseNow() }()
	conn.SetReadLimit(1 << 20)

	var last atomic.Int64 // unix ns of the last message; 0: none
	defer func() {
		if n := last.Load(); n != 0 {
			out.last = time.Unix(0, n)
		}
	}()
	subscribed := make(chan struct{}, 1) // a subscribe-status came
	beat := make(chan struct{}, 1)       // a heartbeat reply came
	full := make(chan struct{}, 1)       // Twelve Data refused a symbol because the key is full
	readErr := make(chan error, 1)
	hand := &handOver{}
	go func() { readErr <- s.read(ctx, conn, &last, hand, subscribed, beat, full) }()
	// quiet is the time since t, spent then being what hand had spent, that
	// the reader was free to read: Twelve Data's silence, not the engine's.
	quiet := func(t time.Time, spentThen time.Duration) time.Duration {
		return time.Since(t) - (hand.spent() - spentThen)
	}

	// A sweep beside the live connection dials off the loop.
	healCtx, stopHeal := context.WithCancel(ctx)
	healed := make(chan []*websocket.Conn, 1)
	var healing sync.WaitGroup
	defer func() {
		stopHeal()
		healing.Wait()
		select {
		case conns := <-healed:
			closeAll(conns)
		default:
		}
	}()
	dialing := false

	var inFlight []string                     // the subscribe waiting for its reply
	var asked time.Time                       // when it went out
	var probed time.Time                      // when the last heartbeat probe for it went out; zero: none yet
	var askedSpent, probedSpent time.Duration // what hand had spent then
	var trial bool                            // inFlight is the first chunk the timer asks again
	var lastEvent time.Time                   // when the last subscribe or unsubscribe went out
	replyTimer := time.NewTimer(s.replyTimeout)
	replyTimer.Stop()
	defer replyTimer.Stop()
	gapTimer := time.NewTimer(s.eventGap) // the gap after lastEvent is over
	gapTimer.Stop()
	defer gapTimer.Stop()
	settled := time.NewTimer(s.sweepSettle) // the swept connections' slots are free
	if len(extras) == 0 {
		settled.Stop()
	}
	defer settled.Stop()
	reask := time.NewTicker(s.reaskEvery)
	defer reask.Stop()
	next := func() error {
		if inFlight != nil {
			return nil
		}
		wait := s.eventGap - time.Since(lastEvent)
		var drop, add []string
		s.mu.Lock()
		switch {
		case len(s.drops) == 0 && len(s.pending) == 0:
		case wait > 0:
			gapTimer.Reset(wait)
		case len(s.drops) > 0:
			drop, s.drops = cut(s.drops, s.chunk)
			for _, sym := range drop {
				delete(s.taken, sym)
			}
			s.askAgain()
		default:
			add, s.pending = cut(s.pending, s.chunk)
		}
		s.mu.Unlock()
		switch {
		case drop != nil:
			lastEvent = time.Now()
			if err := s.send(ctx, conn, request("unsubscribe", drop)); err != nil {
				return err
			}
			s.log.Info("market stream: unsubscribed", "symbols", describe(drop))
			gapTimer.Reset(s.eventGap) // then the rest, and the symbols askAgain queued
		case add != nil:
			lastEvent = time.Now()
			if err := s.send(ctx, conn, request("subscribe", add)); err != nil {
				return err
			}
			inFlight, asked, probed = add, lastEvent, time.Time{}
			askedSpent = hand.spent()
			replyTimer.Reset(s.replyTimeout)
		}
		return nil
	}

	s.mu.Lock()
	s.pending = s.order()
	s.drops = nil
	clear(s.taken)
	clear(s.rejected)
	n := len(s.pending)
	s.mu.Unlock()
	if err := next(); err != nil {
		return out, err
	}
	s.log.Info("market stream connected", "symbols", n, "older_connections_closed", len(extras) > 0)

	heartbeat := time.NewTicker(s.heartbeat)
	defer heartbeat.Stop()
	lastBeat := time.Now()      // the last heartbeat or unsubscribe reply, or the connect
	var beatSpent time.Duration // what hand had spent then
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
			if trial {
				trial = false
				s.mu.Lock()
				if s.lastTook > 0 { // slots are free: ask for the rest too
					s.askAgain()
				}
				s.mu.Unlock()
			}
			if err := next(); err != nil {
				return out, err
			}
		case <-gapTimer.C:
			if err := next(); err != nil {
				return out, err
			}
		case <-settled.C:
			closeAll(extras)
			extras = nil
			s.mu.Lock()
			s.askAgain()
			s.mu.Unlock()
			if err := next(); err != nil {
				return out, err
			}
		case <-full:
			if extras != nil || dialing || time.Since(s.lastSweep) < s.selfHealEvery {
				continue
			}
			s.lastSweep, dialing = time.Now(), true
			s.log.Info("market stream: the key is full; opening extra connections to close older ones of the key")
			healing.Go(func() { healed <- s.dialExtras(healCtx) })
		case conns := <-healed:
			dialing = false
			if len(conns) > 0 {
				extras = conns
				settled.Reset(s.sweepSettle)
			}
		case <-reask.C:
			s.mu.Lock()
			retry := inFlight == nil && len(s.pending) == 0 && len(s.rejected) > 0
			if retry {
				first, _ := cut(s.refusedInUse(), s.chunk)
				for _, sym := range first {
					delete(s.rejected, sym)
				}
				s.pending = append(s.pending, first...)
			}
			s.mu.Unlock()
			if retry {
				trial = true
				if err := next(); err != nil {
					return out, err
				}
			}
		case <-s.wake:
			if err := next(); err != nil {
				return out, err
			}
		case <-beat:
			out.answered = true
			lastBeat, beatSpent = time.Now(), hand.spent()
		case <-heartbeat.C:
			if quiet(lastBeat, beatSpent) >= s.heartbeatTimeout {
				return out, fmt.Errorf("%w: no heartbeat reply for %s", errUnanswered, s.heartbeatTimeout)
			}
			if err := s.send(ctx, conn, heartbeatMessage); err != nil {
				return out, err
			}
		case <-replyTimer.C:
			// Time the reader spent waiting on the engine does not count:
			// replies sat unread meanwhile.
			start, spentThen := asked, askedSpent
			if !probed.IsZero() {
				start, spentThen = probed, probedSpent
			}
			leftProbe := s.replyTimeout - quiet(start, spentThen)
			leftMax := s.maxReplyWait - quiet(asked, askedSpent)
			if left := min(leftProbe, leftMax); left > 0 {
				replyTimer.Reset(left)
				continue
			}
			unanswered := !probed.IsZero() && lastBeat.Before(probed) // the probe got no reply
			switch {
			case leftMax <= 0:
				return out, fmt.Errorf("%w: no reply to subscribe %s within %s",
					errUnanswered, describe(inFlight), s.maxReplyWait)
			case unanswered && last.Load() < probed.UnixNano():
				return out, fmt.Errorf("%w: no reply to subscribe %s within %s, and nothing at all since a heartbeat sent then",
					errUnanswered, describe(inFlight), s.replyTimeout)
			case unanswered:
				// Prices still come: Twelve Data is busy, not gone. The
				// heartbeat check ends a connection that never answers.
				replyTimer.Reset(leftMax)
				continue
			}
			probed, probedSpent = time.Now(), hand.spent()
			if err := s.send(ctx, conn, heartbeatMessage); err != nil {
				return out, err
			}
			replyTimer.Reset(min(s.replyTimeout, leftMax))
		}
	}
}

// heartbeatMessage keeps a connection talking, and probes one that is late
// with a reply.
var heartbeatMessage = map[string]string{"action": "heartbeat"}

// closeAll closes conns normally, without waiting for Twelve Data's replies.
func closeAll(conns []*websocket.Conn) {
	for _, c := range conns {
		go func() { _ = c.Close(websocket.StatusNormalClosure, "") }()
	}
}

// cut splits the first n symbols off list.
func cut(list []string, n int) (head, rest []string) {
	if len(list) <= n {
		return list, nil
	}
	return list[:n:n], list[n:]
}

// sweepExtras is how many connections a sweep opens besides the stream's
// own, which makes the stream's own the 3rd: with Twelve Data's limit of 3
// per key, every older connection is closed by then.
const sweepExtras = 2

// dialExtras opens the extra connections of a sweep. A dial that fails is
// logged and skipped.
func (s *Stream) dialExtras(ctx context.Context) []*websocket.Conn {
	var conns []*websocket.Conn
	for range sweepExtras {
		c, _, err := websocket.Dial(ctx, s.url+"?apikey="+s.apiKey, nil)
		if err != nil {
			s.log.Warn("market stream: a sweep connection failed", "err", s.redact(err))
			continue
		}
		conns = append(conns, c)
	}
	return conns
}

// order lists every symbol in use for a new connection: those the last
// connection had first, then new ones, then those it refused, each first come
// first. Twelve Data takes a subscribe's symbols in order up to the plan's
// limit, so a symbol that streamed keeps its slot. After a restart nothing
// is taken yet, and the engine adds its rules oldest first, so the symbols
// that streamed before come first again, and those a dead connection of the
// old process still holds cost no slot (the key counts a symbol once). Call
// with s.mu held.
func (s *Stream) order() []string {
	rank := func(sym string) int {
		switch {
		case s.taken[sym]:
			return 0
		case s.rejected[sym]:
			return 2
		}
		return 1
	}
	return slices.SortedFunc(maps.Keys(s.symbols), func(a, b string) int {
		return cmp.Or(cmp.Compare(rank(a), rank(b)), cmp.Compare(s.symbols[a], s.symbols[b]))
	})
}

// askAgain queues every refused symbol still in use, first come first: an
// unsubscribe or a sweep frees slots. Call with s.mu held.
func (s *Stream) askAgain() {
	s.pending = append(s.pending, s.refusedInUse()...)
	clear(s.rejected)
}

// refusedInUse lists the refused symbols still in use, first come first.
// Call with s.mu held.
func (s *Stream) refusedInUse() []string {
	var out []string
	for sym := range s.rejected {
		if s.symbols[sym] > 0 {
			out = append(out, sym)
		}
	}
	slices.SortFunc(out, func(a, b string) int { return cmp.Compare(s.symbols[a], s.symbols[b]) })
	return out
}

// settle records what Twelve Data took and refused on this connection, and
// returns the symbols it refused. Twelve Data also lists a symbol the
// connection already holds in fails when a subscribe names it again (it keeps
// streaming): that one stays taken. A refused symbol that no rule uses any
// more holds no slot, so it needs no unsubscribe.
func (s *Stream) settle(took, fails []string) (failed []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastTook = len(took)
	for _, sym := range took {
		s.taken[sym] = true
	}
	for _, sym := range fails {
		if s.taken[sym] {
			continue
		}
		failed = append(failed, sym)
		if s.symbols[sym] > 0 {
			s.rejected[sym] = true
		} else {
			s.drops = slices.DeleteFunc(s.drops, func(d string) bool { return d == sym })
		}
	}
	return failed
}

// describe lists symbols for a log line: at most 10, then how many more.
func describe(symbols []string) string {
	const most = 10
	if len(symbols) <= most {
		return strings.Join(symbols, ",")
	}
	return fmt.Sprintf("%s and %d more", strings.Join(symbols[:most], ","), len(symbols)-most)
}

// request is a subscribe or unsubscribe message for symbols.
func request(action string, symbols []string) any {
	return map[string]any{"action": action, "params": map[string]string{"symbols": strings.Join(symbols, ",")}}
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
		Symbol  string `json:"symbol"`
		Message string `json:"message"` // why; Twelve Data names a full key only
	} `json:"fails"`
	Messages any `json:"messages"`
}

// refused is the reason given for a symbol the feed refused without a cause.
const refused = "Twelve Data's price stream refused this symbol, so its rules get no live prices; " +
	"it is asked again every minute, when another symbol's last rule is deleted, and whenever the stream reconnects"

// streamFull is the reason given for a symbol refused because every stream
// slot of the key is taken.
const streamFull = "Twelve Data's price stream refused this symbol: the stream's symbol limit is full, " +
	"so its rules get no live prices; it is asked again every minute, and when another symbol's last rule is deleted"

// keyFull reports whether Twelve Data's reason for a refusal is a full key.
func keyFull(message string) bool { return strings.Contains(message, "no credits are left") }

// read delivers messages until a read fails or none arrives within
// readTimeout (a silent connection is a dead one; heartbeats keep a live one
// talking). It records what each subscribe-status took and refused, then
// signals subscribed, and full if a refusal was for a full key; it signals
// beat on each heartbeat or unsubscribe reply: either shows the connection
// is alive. The time it spends handing prices to onTick goes on hand, and
// when each message came on last.
func (s *Stream) read(ctx context.Context, conn *websocket.Conn, last *atomic.Int64, hand *handOver,
	subscribed, beat, full chan<- struct{}) error {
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
		last.Store(received.UnixNano())
		var m message
		if err := json.Unmarshal(data, &m); err != nil {
			s.log.Warn("market stream: bad message", "err", err)
			continue
		}
		switch m.Event {
		case "price":
			if m.Symbol != "" && m.Timestamp > 0 {
				s.log.Debug("tick", "symbol", m.Symbol, "price", m.Price)
				hand.start()
				s.onTick(m.Symbol, m.Price, tickMinute(m.Timestamp, received), received.UTC())
				hand.end()
			}
		case "subscribe-status":
			var took, fails []string
			reasons := map[string]string{}
			isFull := false
			for _, ok := range m.Success {
				took = append(took, ok.Symbol)
			}
			for _, f := range m.Fails {
				fails = append(fails, f.Symbol)
				if keyFull(f.Message) {
					reasons[f.Symbol], isFull = streamFull, true
				}
			}
			failed := s.settle(took, fails)
			for _, sym := range took {
				s.onStatus(sym, "")
			}
			for _, sym := range failed {
				s.onStatus(sym, cmp.Or(reasons[sym], refused))
			}
			if len(m.Fails) > 0 || m.Status != "ok" {
				s.log.Warn("market stream: subscribe refused symbols", "status", m.Status,
					"refused", describe(fails), "key_full", isFull, "messages", m.Messages)
			}
			if isFull {
				signal(full)
			}
			signal(subscribed)
		case "heartbeat", "unsubscribe-status":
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
