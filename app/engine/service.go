package engine

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/bardrop/alert-engine/app/alert"
	"github.com/bardrop/alert-engine/app/condition"
	"github.com/bardrop/alert-engine/app/market"
	"github.com/bardrop/alert-engine/app/rule"
	"github.com/bardrop/alert-engine/internal/web"
)

const (
	queueSize      = 4096 // a full queue blocks producers; ticks are never dropped
	maxBatch       = 1000 // events applied per commit
	warmUpsAtATime = 4    // concurrent warm-up fetches
	maxWarmRetry   = 10 * time.Minute
	maxWarmTries   = 8 // about 35 min of tries, as the wait doubles from 30 s up to maxWarmRetry
)

// History gives closed candles to warm up live symbols' indicators:
// *market.Client in the app, a fake in tests.
type History interface {
	TimeSeries(ctx context.Context, symbol, interval string, n int) ([]market.Candle, error)
}

// Engine evaluates stream rules. Create it with New, call Load, then Run.
type Engine struct {
	repo   *repository
	feed   Feed
	hist   History
	log    *slog.Logger
	events chan event
	done   chan struct{} // closed when Run returns

	warmCtx    context.Context // cancelled when Run returns: stops warm-up fetches
	warmCancel context.CancelFunc
	warmSlots  chan struct{} // bounds concurrent warm-up fetches
	warmRetry  time.Duration // the first wait before a failed warm-up is tried again; it doubles up to maxWarmRetry

	// The last committed price of each symbol, for readers outside the loop.
	pricesMu sync.RWMutex
	prices   map[string]quote

	problems rule.ProblemSet // what keeps rules from working, for GET /rules

	// Owned by the loop goroutine (and by Load, before Run starts).
	symbols map[string]*symbol
	slots   map[string][]*slot // by rule ID
	warming map[string]bool    // "symbol interval" pairs with a warm-up requested
}

// New returns an Engine that stores into db, subscribes feed to the live
// symbols of its rules and warms their indicators up from hist.
func New(db *sql.DB, feed Feed, hist History, log *slog.Logger) *Engine {
	warmCtx, warmCancel := context.WithCancel(context.Background())
	return &Engine{
		repo:       &repository{db: db, alerts: alert.NewRepository(db)},
		feed:       feed,
		hist:       hist,
		log:        log,
		events:     make(chan event, queueSize),
		done:       make(chan struct{}),
		warmCtx:    warmCtx,
		warmCancel: warmCancel,
		warmSlots:  make(chan struct{}, warmUpsAtATime),
		warmRetry:  30 * time.Second,
		prices:     map[string]quote{},
		symbols:    map[string]*symbol{},
		slots:      map[string][]*slot{},
		warming:    map[string]bool{},
	}
}

// Load restores the saved state and indexes the stream rules. Call it once,
// before Run.
func (e *Engine) Load(ctx context.Context, rules []rule.Rule) error {
	saved, err := e.repo.loadSymbols(ctx)
	if err != nil {
		return err
	}
	for name, st := range saved {
		s := e.symbol(name)
		s.price, s.time, s.minute = st.Price, fromUnixNano(st.Time), fromUnixNano(st.Minute)
		if s.ticked = st.Time > 0; s.ticked {
			e.prices[name] = quote{price: s.price, at: s.time}
		}
		for interval, c := range st.Open {
			s.ensureSeries(interval).open = &candle{start: time.Unix(0, c.Start).UTC(), close: c.Close, last: fromUnixNano(c.Last)}
		}
	}
	if err := e.repo.loadCandles(ctx, func(name, interval string, c candle) {
		sr := e.symbol(name).ensureSeries(interval)
		sr.closed = append(sr.closed, c)
	}); err != nil {
		return err
	}
	for _, s := range e.symbols {
		for _, sr := range s.series {
			sr.closed = sr.closed[max(0, len(sr.closed)-maxCandles):]
		}
	}
	states, err := e.repo.loadRuleStates(ctx)
	if err != nil {
		return err
	}
	for i := range rules {
		e.addRule(&rules[i], states)
	}
	e.log.Info("engine loaded", "rules", len(e.slots), "symbols", len(e.symbols))
	return nil
}

// Run is the loop. It blocks for one event, drains up to maxBatch more,
// applies them in order and commits once. It returns nil when ctx ends and
// an error if a commit fails: the process should then exit and restart from
// the last commit (fail-stop) rather than run on unsaved state.
func (e *Engine) Run(ctx context.Context) error {
	defer close(e.done)
	defer e.warmCancel()
	b := &batch{}
	for {
		select {
		case <-ctx.Done():
			return nil
		case ev := <-e.events:
			ev.apply(e, b)
		}
	drain:
		for range maxBatch - 1 {
			select {
			case ev := <-e.events:
				ev.apply(e, b)
			default:
				break drain
			}
		}
		// The batch commits even if shutdown starts now.
		if err := e.flush(context.WithoutCancel(ctx), b); err != nil {
			return err
		}
	}
}

// quote is a symbol's price and the time of its tick.
type quote struct {
	price float64
	at    time.Time
}

// LastPrice returns the last committed tick of symbol. It is safe to call
// from any goroutine.
func (e *Engine) LastPrice(symbol string) (price float64, at time.Time, ok bool) {
	e.pricesMu.RLock()
	defer e.pricesMu.RUnlock()
	q, ok := e.prices[symbol]
	return q.price, q.at, ok
}

// Live feeds a tick from the market stream. It blocks while the queue is full.
// A price at 0 or below is a feed glitch: it is dropped with a warning.
func (e *Engine) Live(t Tick) {
	if !goodPrice(t.Price) {
		e.log.Warn("live tick dropped: its price is not above 0", "symbol", t.Symbol, "price", t.Price)
		return
	}
	_ = e.send(context.Background(), liveTick(t))
}

// Eval applies ticks from POST /eval/ticks through the same path as live
// ticks. It returns after their alerts are committed. A bad request gives
// *ValidationError and applies nothing.
func (e *Engine) Eval(ctx context.Context, ticks []Tick) (int, error) {
	req := &evalTicks{ticks: ticks, reply: make(chan error, 1)}
	if err := e.send(ctx, req); err != nil {
		return 0, err
	}
	select {
	case err := <-req.reply:
		if err != nil {
			return 0, err
		}
		return len(ticks), nil
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-e.done:
		return 0, ErrStopped
	}
}

// RuleAdded indexes a new stream rule (rule.Listener).
func (e *Engine) RuleAdded(r rule.Rule) {
	if r.Kind == condition.Stream {
		_ = e.send(context.Background(), ruleAdded(r))
	}
}

// RuleRemoved stops evaluating a rule (rule.Listener).
func (e *Engine) RuleRemoved(r rule.Rule) {
	if r.Kind == condition.Stream {
		_ = e.send(context.Background(), ruleRemoved(r))
	}
}

func (e *Engine) send(ctx context.Context, ev event) error {
	select {
	case e.events <- ev:
		return nil
	case <-e.done:
		return ErrStopped
	case <-ctx.Done():
		return ctx.Err()
	}
}

// event is anything the loop applies, in arrival order.
type event interface{ apply(e *Engine, b *batch) }

type (
	liveTick    Tick
	ruleAdded   rule.Rule
	ruleRemoved rule.Rule
	evalTicks   struct {
		ticks []Tick
		reply chan error // buffered: the loop never waits on a caller
	}
	warmUp struct {
		symbol, interval string
		candles          []candle
	}
)

func (t liveTick) apply(e *Engine, b *batch) { e.tick(Tick(t), b) }

func (r ruleAdded) apply(e *Engine, _ *batch) {
	x := rule.Rule(r)
	e.addRule(&x, nil)
}

// apply stops evaluating the rule. A live symbol left without rules is
// dropped from the feed, and its warm-ups are forgotten: if a rule needs it
// again, its candles may have a hole, so they are fetched again.
func (r ruleRemoved) apply(e *Engine, _ *batch) {
	var unused []string
	for _, sl := range e.slots[r.ID] {
		sl.removed = true
		s := sl.sym
		s.slots = slices.DeleteFunc(s.slots, func(x *slot) bool { return x == sl })
		if len(s.slots) == 0 && !strings.HasPrefix(s.name, EvalPrefix) {
			unused = append(unused, s.name)
			for interval := range s.series {
				delete(e.warming, s.name+" "+interval)
			}
		}
	}
	delete(e.slots, r.ID)
	if len(unused) > 0 {
		e.feed.Unsubscribe(unused...)
	}
}

// apply replaces the history with the API's. The indicators jump, but no
// candle closed: each rule on the symbol judges its next cross from the new
// values (Rebase), so a warm-up never fires a cross by itself.
func (w warmUp) apply(e *Engine, b *batch) {
	s := e.symbol(w.symbol)
	s.ensureSeries(w.interval).warm(w.candles)
	b.touchSymbol(s)
	env := streamEnv{s}
	for _, sl := range s.slots {
		sl.rule.Parsed.Rebase(env, &sl.st)
		b.touchSlot(sl)
	}
	e.log.Info("warmed up", "symbol", w.symbol, "interval", w.interval, "candles", len(w.candles))
}

func (req *evalTicks) apply(e *Engine, b *batch) {
	if err := e.checkEval(req.ticks); err != nil {
		req.reply <- err
		return
	}
	for _, t := range req.ticks {
		e.tick(t, b)
	}
	b.waiters = append(b.waiters, req)
}

// checkEval rejects the whole request if any tick is not for an EVAL: symbol
// or is older than the symbol's previous tick (in this request or saved).
func (e *Engine) checkEval(ticks []Tick) error {
	last := map[string]time.Time{}
	for i, t := range ticks {
		if !strings.HasPrefix(t.Symbol, EvalPrefix) {
			return &ValidationError{fmt.Sprintf(
				"ticks[%d]: symbol %q does not start with %q; this endpoint feeds only EVAL: symbols, live symbols come from the market stream",
				i, t.Symbol, EvalPrefix)}
		}
		prev, seen := last[t.Symbol]
		if s := e.symbols[t.Symbol]; !seen && s != nil && s.ticked {
			prev, seen = s.time, true
		}
		if seen && t.Time.Before(prev) {
			return &ValidationError{fmt.Sprintf(
				"ticks[%d]: %s timestamp %s is before the previous tick (%s); send each symbol's ticks in time order",
				i, t.Symbol, web.FormatTime(t.Time), web.FormatTime(prev))}
		}
		last[t.Symbol] = t.Time
	}
	return nil
}

// tick updates the symbol and checks only the rules on that symbol. A price
// for an older minute than the newest one is late: it corrects a closed
// candle but is not the current price. The rules are rechecked only if it
// changed the candles, with crosses held false, as no candle closed.
func (e *Engine) tick(t Tick, b *batch) {
	s := e.symbol(t.Symbol)
	m := t.minute()
	late := s.ticked && m.Before(s.minute)
	corrected := false
	for _, sr := range s.series {
		// A candle that closes feeds the indicators before rules run.
		corrected = sr.add(m, t.Price) || corrected
	}
	b.touchSymbol(s)
	if !late {
		s.price, s.time, s.minute, s.ticked = t.Price, t.Time, m, true
	}
	if len(s.slots) == 0 || (late && !corrected) {
		return
	}
	env := streamEnv{s}
	detected := time.Now().UTC()
	check := (*condition.Condition).Step
	if late {
		check = (*condition.Condition).Recheck
	}
	for _, sl := range s.slots {
		fired, values := check(sl.rule.Parsed, env, &sl.st)
		b.touchSlot(sl)
		if !fired {
			continue
		}
		b.alerts = append(b.alerts, alert.Alert{
			ID:          fmt.Sprintf("%s:%s:%d", sl.rule.ID, s.name, sl.st.FireSeq),
			UserID:      sl.rule.UserID,
			RuleID:      sl.rule.ID,
			Symbol:      s.name,
			TriggeredAt: t.Time,
			DetectedAt:  detected,
			Values:      alert.Numbers(values),
		})
	}
}

// addRule indexes a stream rule on each of its symbols, with saved state
// when there is some, and subscribes the live ones.
func (e *Engine) addRule(r *rule.Rule, saved map[stateKey]condition.State) {
	if r.Kind != condition.Stream || e.slots[r.ID] != nil {
		return
	}
	var live []string
	for _, name := range r.Symbols {
		s := e.symbol(name)
		sl := &slot{rule: r, sym: s, st: saved[stateKey{r.ID, name}]}
		s.slots = append(s.slots, sl)
		e.slots[r.ID] = append(e.slots[r.ID], sl)
		isLive := !strings.HasPrefix(name, EvalPrefix)
		for _, spec := range r.Parsed.Indicators {
			if err := s.ensureSeries(spec.Interval).ensure(spec); err != nil {
				e.log.Error("indicator", "rule", r.ID, "symbol", name, "err", err)
			}
			if isLive {
				e.requestWarmUp(name, spec.Interval)
			}
		}
		if isLive {
			live = append(live, name)
		}
	}
	if len(live) > 0 {
		e.feed.Subscribe(live...)
	}
}

// symbol returns the state of a symbol, creating it. EVAL: symbols build
// candles for every interval from their first tick, so a rule added later
// reads indicators over all the ticks sent so far.
func (e *Engine) symbol(name string) *symbol {
	s := e.symbols[name]
	if s == nil {
		s = newSymbol(name)
		if strings.HasPrefix(name, EvalPrefix) {
			for _, interval := range condition.StreamIntervals() {
				s.ensureSeries(interval)
			}
		}
		e.symbols[name] = s
	}
	return s
}

// requestWarmUp fetches closed candles for a live (symbol, interval) once per
// process, off the loop. They arrive as a warmUp event. Meanwhile the
// indicators warm from live candles.
func (e *Engine) requestWarmUp(symbol, interval string) {
	key := symbol + " " + interval
	if e.warming[key] {
		return
	}
	e.warming[key] = true
	go e.warmUp(symbol, interval)
}

// warmUp fetches until it works, waiting longer after each failure. It stops
// if the API refuses the request (such as an unknown symbol), as asking again
// gets the same answer, and after maxWarmTries, so a broken pair spends a
// bounded number of credits.
func (e *Engine) warmUp(symbol, interval string) {
	wait := e.warmRetry
	for try := 1; ; try++ {
		candles, err := e.fetchCandles(symbol, interval)
		switch {
		case err == nil:
			e.problems.Clear(symbol, historyTopic(interval))
			_ = e.send(e.warmCtx, warmUp{symbol: symbol, interval: interval, candles: candles})
			return
		case e.warmCtx.Err() != nil:
			return
		case market.Rejected(err), try == maxWarmTries:
			e.log.Warn("warm-up gave up; indicators will warm from live candles", "symbol", symbol, "interval", interval, "tries", try, "err", err)
			e.problems.Set(symbol, historyTopic(interval), fmt.Sprintf(
				"no %s history: the warm-up gave up after %d tries (%v); its indicators are not ready until enough live candles close",
				interval, try, err))
			return
		}
		e.log.Warn("warm-up failed; trying again", "symbol", symbol, "interval", interval, "in", wait, "err", err)
		select {
		case <-time.After(wait):
		case <-e.warmCtx.Done():
			return
		}
		wait = min(2*wait, maxWarmRetry)
	}
}

// fetchCandles gets the closed candles, holding one of the warm-up slots.
func (e *Engine) fetchCandles(symbol, interval string) ([]candle, error) {
	select {
	case e.warmSlots <- struct{}{}:
		defer func() { <-e.warmSlots }()
	case <-e.warmCtx.Done():
		return nil, e.warmCtx.Err()
	}
	got, err := e.hist.TimeSeries(e.warmCtx, symbol, interval, maxCandles)
	if err != nil {
		return nil, err
	}
	candles := make([]candle, len(got))
	for i, c := range got {
		candles[i] = candle{start: c.Start.UTC(), close: c.Close}
	}
	return candles, nil
}

// batch collects what one loop turn changed.
type batch struct {
	alerts  []alert.Alert
	slots   []*slot
	symbols []*symbol
	waiters []*evalTicks
}

func (b *batch) touchSlot(sl *slot) {
	if !sl.dirty {
		sl.dirty = true
		b.slots = append(b.slots, sl)
	}
}

func (b *batch) touchSymbol(s *symbol) {
	if !s.dirty {
		s.dirty = true
		b.symbols = append(b.symbols, s)
	}
}

// flush commits the batch, answers the eval callers and resets the batch.
func (e *Engine) flush(ctx context.Context, b *batch) error {
	var err error
	if len(b.slots) > 0 || len(b.symbols) > 0 || len(b.alerts) > 0 {
		err = e.repo.commit(ctx, b)
	}
	for _, w := range b.waiters {
		w.reply <- err
	}
	if err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	for _, sl := range b.slots {
		sl.dirty = false
	}
	e.pricesMu.Lock()
	for _, s := range b.symbols {
		s.dirty = false
		for _, sr := range s.series {
			sr.committed()
		}
		if s.ticked {
			e.prices[s.name] = quote{price: s.price, at: s.time}
		}
	}
	e.pricesMu.Unlock()
	if len(b.alerts) > 0 {
		e.log.Info("alerts", "count", len(b.alerts))
	}
	*b = batch{alerts: b.alerts[:0], slots: b.slots[:0], symbols: b.symbols[:0], waiters: b.waiters[:0]}
	return nil
}
