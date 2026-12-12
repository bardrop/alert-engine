package engine

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"maps"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/bardrop/alert-engine/app/alert"
	"github.com/bardrop/alert-engine/app/condition"
	"github.com/bardrop/alert-engine/app/indicator"
	"github.com/bardrop/alert-engine/app/market"
	"github.com/bardrop/alert-engine/app/rule"
	"github.com/bardrop/alert-engine/internal/db"
	"github.com/bardrop/alert-engine/internal/web"
)

const (
	queueSize      = 4096 // a full queue blocks producers; ticks are never dropped
	maxBatch       = 1000 // events applied per commit
	warmUpsAtATime = 4    // concurrent warm-up fetches
	maxWarmRetry   = 10 * time.Minute
	maxWarmTries   = 8           // about 35 min of tries, as the wait doubles from 30 s up to maxWarmRetry
	evalIdle       = time.Minute // an EVAL: symbol with no rule and no tick this long is dropped

	// The REST API can be minutes behind the stream, so a warm-up can end
	// minutes before the first live candle. It is asked again every
	// refillWait (30 s) up to maxRefills times, 7.5 min: a value comes at
	// most 30 s after the API caught up. An API whose newest candle is more
	// than maxAPILag old is not late: the symbol had no trades, or the market
	// was closed.
	maxRefills = 15
	maxAPILag  = 10 * time.Minute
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
	refillWait time.Duration // the wait before a warm-up with a hole is asked again

	// The last committed price of each symbol, for readers outside the loop.
	pricesMu sync.RWMutex
	prices   map[string]quote

	problems rule.ProblemSet // what keeps rules from working, for GET /rules

	// Owned by the loop goroutine (and by Load, before Run starts).
	symbols map[string]*symbol
	slots   map[string][]*slot // by rule ID
	warming map[string]int     // the most candles asked by a warm-up, by "symbol interval"
	// warmScopes holds the context of each live series' warm-ups, by
	// "symbol interval". It ends when the series goes, so a warm-up still
	// waiting for a slot or a credit stops before it pays.
	warmScopes map[string]warmScope
	idle       map[string]*symbol  // EVAL: symbols with no rule: dropped after evalIdle with no tick
	evalLast   map[string]tickMark // when dropped EVAL: symbols last ticked
	freed      int                 // candles dropped since memory last went back to the OS
	freedAt    time.Time           // when memory last went back

	now       func() time.Time                     // the wall clock; tests stop it
	freeOS    func()                               // gives freed memory back to the OS
	rebuild   func(context.Context, *sql.DB) error // gives an old database file the new settings
	freeAfter int                                  // candles dropped before memory goes back to the OS
	idleEvery time.Duration                        // how often the loop looks for idle EVAL: symbols
}

// New returns an Engine that stores into conn, subscribes feed to the live
// symbols of its rules and warms their indicators up from hist.
func New(conn *sql.DB, feed Feed, hist History, log *slog.Logger) *Engine {
	warmCtx, warmCancel := context.WithCancel(context.Background())
	return &Engine{
		repo:       &repository{db: conn, alerts: alert.NewRepository(conn)},
		feed:       feed,
		hist:       hist,
		log:        log,
		events:     make(chan event, queueSize),
		done:       make(chan struct{}),
		warmCtx:    warmCtx,
		warmCancel: warmCancel,
		warmSlots:  make(chan struct{}, warmUpsAtATime),
		warmRetry:  30 * time.Second,
		refillWait: 30 * time.Second,
		prices:     map[string]quote{},
		symbols:    map[string]*symbol{},
		slots:      map[string][]*slot{},
		warming:    map[string]int{},
		warmScopes: map[string]warmScope{},
		idle:       map[string]*symbol{},
		evalLast:   map[string]tickMark{},
		now:        time.Now,
		freeOS:     debug.FreeOSMemory,
		rebuild:    db.Rebuild,
		freeAfter:  1 << 14,
		idleEvery:  5 * time.Second,
	}
}

// Load restores the saved state of the symbols the rules read and indexes
// the rules. The saved rows of other symbols go; an EVAL: one keeps its last
// tick time. Call it once, before Run.
func (e *Engine) Load(ctx context.Context, rules []rule.Rule) error {
	start, step := time.Now(), time.Now()
	took := func() int64 { // ms since the last step
		ms := time.Since(step).Milliseconds()
		step = time.Now()
		return ms
	}
	keep := keepsOf(rules)
	names := slices.Sorted(maps.Keys(keep))
	if _, err := e.repo.convertCandles(ctx, names, keep); err != nil {
		return fmt.Errorf("convert candles: %w", err)
	}
	// The rebuild only shrinks the file and speeds up reads: a file that
	// keeps its old settings still works, so a failure must not stop every
	// boot. It is tried again at the next one.
	if err := e.rebuild(ctx, e.repo.db); err != nil {
		e.log.Warn("could not rebuild the database file; it keeps its old settings", "err", err)
	}
	convertMS := took()
	saved, err := e.repo.loadSymbols(ctx)
	if err != nil {
		return err
	}
	b := &batch{}
	for name, st := range saved {
		e.restore(name, st, keep[name], b)
	}
	symbolsMS := took()
	candles := 0
	if err := e.repo.loadCandles(ctx, names, func(name, interval string, rows [][]byte) error {
		n := keep[name][interval]
		if n == 0 { // no rule reads it any more
			b.dropSeries(name, interval)
			return nil
		}
		cs, cut, err := unpackTail(rows, n)
		if err != nil {
			return err
		}
		candles += len(cs)
		s := e.symbol(name)
		sr := s.ensureSeries(interval)
		sr.keep, sr.closed = n, cs
		sr.restored = len(cs) > 0
		if cut { // the older saved candles go at the first commit
			sr.trimmed = true
			b.touchSymbol(s)
		}
		return nil
	}); err != nil {
		return err
	}
	candlesMS := took()
	states, err := e.repo.loadRuleStates(ctx)
	if err != nil {
		return err
	}
	statesMS := took()
	for i := range rules {
		e.addRule(&rules[i], states)
	}
	for name, s := range e.symbols { // what was ready before the restart stays ready
		ready := saved[name].Ready
		for interval, sr := range s.series {
			for key, in := range sr.inds {
				// State saved before ready lists existed has none: its
				// instances count as ready by their candles, as then.
				in.ready = slices.Contains(ready[interval], key) || (ready == nil && sr.counts(in))
			}
		}
	}
	e.warmLive(names)
	rulesMS := took()
	deleted := len(b.dropped) > 0 || len(b.series) > 0
	if err := e.flush(ctx, b); err != nil {
		return err
	}
	if deleted {
		if err := e.repo.vacuum(ctx); err != nil {
			e.log.Warn("vacuum failed", "err", err)
		}
	}
	e.log.Info("engine loaded", "rules", len(e.slots), "symbols", len(e.symbols), "candles", candles,
		"convert_ms", convertMS, "symbols_ms", symbolsMS, "candles_ms", candlesMS, "rule_states_ms", statesMS,
		"rules_ms", rulesMS, "save_ms", took(), "total_ms", time.Since(start).Milliseconds())
	return nil
}

// restore loads the saved state of a symbol a rule reads (keep is what its
// series keep). Another symbol is not loaded and its rows go; an EVAL: one
// keeps its last tick time.
func (e *Engine) restore(name string, st symbolState, keep map[string]int, b *batch) {
	if keep == nil {
		switch {
		case !strings.HasPrefix(name, EvalPrefix) || st.Time == 0:
			b.dropped = append(b.dropped, dropped{name: name})
		case st.NoPrice: // dropped before: its row is just its last tick time
			e.evalLast[name] = tickMark{time: fromUnixNano(st.Time), minute: fromUnixNano(st.Minute)}
		default:
			mark := tickMark{time: fromUnixNano(st.Time), minute: fromUnixNano(st.Minute)}
			e.evalLast[name] = mark
			b.dropped = append(b.dropped, dropped{name: name, last: &mark})
		}
		return
	}
	s := e.symbol(name)
	s.time, s.minute = fromUnixNano(st.Time), fromUnixNano(st.Minute)
	for interval, n := range st.Warmed {
		if keep[interval] > 0 {
			s.ensureSeries(interval).warmed = min(n, keep[interval])
		}
	}
	if st.NoPrice {
		return
	}
	s.price = st.Price
	if s.ticked = st.Time > 0; s.ticked {
		e.prices[name] = quote{price: s.price, at: s.time}
	}
	for interval, c := range st.Open {
		if keep[interval] > 0 {
			s.ensureSeries(interval).open = &candle{start: c.Start, close: c.Close, last: c.Last}
		}
	}
}

// keepsOf is how many closed candles each series of the rules' symbols
// keeps, by symbol and interval: what addRule sizes them to.
func keepsOf(rules []rule.Rule) map[string]map[string]int {
	keep := map[string]map[string]int{}
	for _, r := range rules {
		if r.Kind != condition.Stream {
			continue
		}
		for _, name := range r.Symbols {
			k := keep[name]
			if k == nil {
				k = map[string]int{}
				keep[name] = k
			}
			if strings.HasPrefix(name, EvalPrefix) {
				for _, interval := range condition.StreamIntervals() {
					k[interval] = maxCandles
				}
			}
			for _, spec := range r.Parsed.Indicators {
				need, _ := indicator.Need(spec.Name, spec.Params) // a bad spec gets no indicator: addRule logs it
				k[spec.Interval] = max(k[spec.Interval], need)
			}
		}
	}
	return keep
}

// Run is the loop. It blocks for one event, drains up to maxBatch more,
// applies them in order and commits once. It returns nil when ctx ends and
// an error if a commit fails: the process should then exit and restart from
// the last commit (fail-stop) rather than run on unsaved state.
func (e *Engine) Run(ctx context.Context) error {
	defer close(e.done)
	defer e.warmCancel()
	idle := time.NewTicker(e.idleEvery)
	defer idle.Stop()
	b := &batch{}
	for {
		select {
		case <-ctx.Done():
			return nil
		case ev := <-e.events:
			ev.apply(e, b)
		case <-idle.C:
			e.dropIdle(b)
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
		e.giveBack(context.WithoutCancel(ctx))
	}
}

// giveBack hands memory back to the OS, and free pages back to the file
// system, after big drops, at most once a minute: the heap and the file
// shrink when rules go.
func (e *Engine) giveBack(ctx context.Context) {
	if e.freed < e.freeAfter || e.now().Sub(e.freedAt) < time.Minute {
		return
	}
	e.freed, e.freedAt = 0, e.now()
	if err := e.repo.vacuum(ctx); err != nil {
		e.log.Warn("vacuum failed", "err", err)
	}
	go e.freeOS()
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
		n                int // candles asked
		candles          []candle
		at               time.Time // when they were fetched
		refill           bool      // asked again for a gap
		failed           bool      // that refill got no candles
	}
)

func (t liveTick) apply(e *Engine, b *batch) { e.tick(Tick(t), b) }

func (r ruleAdded) apply(e *Engine, _ *batch) {
	x := rule.Rule(r)
	e.addRule(&x, nil)
	e.warmLive(x.Symbols)
}

// apply stops evaluating the rule. A live symbol left without rules is
// dropped, from the feed too: if a rule needs it again, its candles may have
// a hole, so they are fetched again. An EVAL: symbol left without rules is
// dropped once idle. On the other symbols, what no rule reads any more goes.
func (r ruleRemoved) apply(e *Engine, b *batch) {
	var unused []string
	for _, sl := range e.slots[r.ID] {
		sl.removed = true
		s := sl.sym
		s.slots = slices.DeleteFunc(s.slots, func(x *slot) bool { return x == sl })
		switch {
		case len(s.slots) > 0:
			e.prune(s, b)
		case s.eval:
			e.prune(s, b)
			e.watchIdle(s)
		default:
			unused = append(unused, s.name)
			e.drop(s, b)
		}
	}
	delete(e.slots, r.ID)
	if len(unused) > 0 {
		e.feed.Unsubscribe(unused...)
	}
}

// watchIdle starts the idle minute of an EVAL: symbol with no rule.
func (e *Engine) watchIdle(s *symbol) {
	s.seen = e.now()
	e.idle[s.name] = s
}

// dropIdle drops the EVAL: symbols that had no rule and no tick for
// evalIdle.
func (e *Engine) dropIdle(b *batch) {
	now := e.now()
	for name, s := range e.idle {
		switch {
		case len(s.slots) > 0:
			delete(e.idle, name) // a rule came
		case now.Sub(s.seen) >= evalIdle:
			e.drop(s, b)
		}
	}
}

// drop forgets a symbol no rule reads: its candles, indicators, price and
// problems, in memory now and in the database at the commit. An EVAL:
// symbol keeps its last tick time, so an older tick is still out of order.
func (e *Engine) drop(s *symbol, b *batch) {
	s.dropped = true
	delete(e.symbols, s.name)
	delete(e.idle, s.name)
	for interval, sr := range s.series {
		e.forgetWarmUps(s.name + " " + interval)
		e.freed += cap(sr.closed)
	}
	e.problems.Replace(s.name, nil)
	gone := dropped{name: s.name}
	if s.eval && !s.time.IsZero() {
		gone.last = &tickMark{time: s.time, minute: s.minute}
		e.evalLast[s.name] = *gone.last
	}
	b.dropped = append(b.dropped, gone)
}

// prune drops the indicator instances no rule on the symbol reads. A live
// series left without any goes, with its saved candles; the others keep only
// what their indicators still need. EVAL: series stay: they keep maxCandles
// for rules added later.
func (e *Engine) prune(s *symbol, b *batch) {
	used := map[string]bool{} // by interval + " " + instance key
	for _, sl := range s.slots {
		for _, spec := range sl.rule.Parsed.Indicators {
			used[spec.Interval+" "+instanceKey(spec)] = true
		}
	}
	for interval, sr := range s.series {
		for key := range sr.inds {
			if !used[interval+" "+key] {
				delete(sr.inds, key)
			}
		}
		if s.eval {
			continue
		}
		key := s.name + " " + interval
		if len(sr.inds) == 0 {
			delete(s.series, interval)
			e.forgetWarmUps(key)
			e.problems.Clear(s.name, historyTopic(interval))
			e.freed += cap(sr.closed)
			b.dropSeries(s.name, interval)
			continue
		}
		if cut := sr.resize(sr.need()); cut > 0 {
			e.freed += cut
			b.touchSymbol(s)
		}
		// A warm-up for more is cut to keep: a bigger need fetches again.
		e.warming[key] = min(e.warming[key], sr.keep)
	}
}

// apply replaces the history with the API's. The indicators jump, but no
// candle closed: each rule on the symbol judges its next cross from the new
// values (Rebase), so a warm-up never fires a cross by itself. It is dropped
// if no rule reads the series any more, or if a warm-up for more candles
// came first. Then the series is checked for a gap before its first live
// candle. A failed one only ends what waited for it: a refill, or the
// check of candles loaded from the database, which then count as they are.
func (w warmUp) apply(e *Engine, b *batch) {
	s := e.symbols[w.symbol]
	if s == nil || s.series[w.interval] == nil {
		return
	}
	sr := s.series[w.interval]
	sr.restored = false
	if sr.fetching > 0 { // 0 if the series went and came back while this was on its way
		sr.fetching--
	}
	if w.refill {
		sr.refilling = false
	}
	if !w.failed && w.n >= sr.warmed {
		sr.warmed = w.n
		sr.fetched = w.at.UnixNano()
		sr.landed = time.Now()
		if len(w.candles) > 0 {
			sr.apiEnd = w.candles[len(w.candles)-1].start
		}
		sr.warm(w.candles)
		b.touchSymbol(s)
		env := streamEnv{s}
		for _, sl := range s.slots {
			sl.rule.Parsed.Rebase(env, &sl.st)
			b.touchSlot(sl)
		}
		e.log.Info("warmed up", "symbol", w.symbol, "interval", w.interval, "candles", len(w.candles))
	}
	e.checkGap(s, sr)
}

// checkGap asks for the warm-up again when the series has a gap before its
// first live candle: every refillWait, up to maxRefills times. A gap still
// there after that is read across, and the rules on the symbol say so.
func (e *Engine) checkGap(s *symbol, sr *series) {
	from, to, ok := sr.gap()
	switch {
	case !ok:
		sr.refills, sr.accepted = 0, false
	case sr.refilling:
	case sr.accepted || sr.refills == maxRefills:
		first := time.Unix(0, from).UTC().Format(time.DateTime)
		last := time.Unix(0, to-int64(sr.d)).UTC().Format(time.DateTime)
		if !sr.accepted {
			sr.accepted = true
			e.log.Warn("warm-up gap stayed; indicators read across it", "symbol", s.name, "interval", sr.interval,
				"first", first, "last", last)
		}
		e.problems.Set(s.name, historyTopic(sr.interval), fmt.Sprintf(
			"the %s history has a hole: candles missing between %s and %s UTC, though the price feed was live after it; Twelve Data still had none after %d more tries, so indicators read across it until it leaves their window",
			sr.interval, first, last, maxRefills))
	default:
		sr.refills++
		sr.refilling = true
		e.refill(s.name, sr.interval, e.refillWait)
	}
}

// refillDue is a refill whose wait is over. It asks for what the series
// keeps now: a rule that needs more may have come meanwhile, and a smaller
// warm-up would be thrown away. It asks for nothing if the gap closed
// meanwhile (a warm-up or late prices filled it), or while another warm-up
// of the series is on its way, such as a new rule's waiting for a credit:
// that one brings the API's newest candles, and its landing checks the gap
// again and plans the next refill. If another warm-up landed meanwhile,
// the API was just asked: the refill waits until refillWait after that, as
// the same try.
type refillDue struct{ symbol, interval string }

func (r refillDue) apply(e *Engine, _ *batch) {
	s := e.symbols[r.symbol]
	if s == nil || s.series[r.interval] == nil {
		return
	}
	sr := s.series[r.interval]
	_, _, ok := sr.gap()
	rest := e.refillWait - time.Since(sr.landed) // above 0: a warm-up landed less than refillWait ago
	switch {
	case !ok:
		sr.refilling = false
		e.checkGap(s, sr)
	case sr.fetching > 0:
		sr.refilling = false
	case rest > 0:
		e.refill(r.symbol, r.interval, rest)
	default:
		sr.fetching++
		go e.warmUp(e.scope(r.symbol+" "+r.interval), r.symbol, r.interval, sr.keep, true)
	}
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
// or is older than the symbol's previous tick (in this request or saved,
// also of a dropped symbol).
func (e *Engine) checkEval(ticks []Tick) error {
	last := map[string]time.Time{}
	for i, t := range ticks {
		if !strings.HasPrefix(t.Symbol, EvalPrefix) {
			return &ValidationError{fmt.Sprintf(
				"ticks[%d]: symbol %q does not start with %q; this endpoint feeds only EVAL: symbols, live symbols come from the market stream",
				i, t.Symbol, EvalPrefix)}
		}
		prev, seen := last[t.Symbol]
		if !seen {
			if s := e.symbols[t.Symbol]; s != nil && !s.time.IsZero() {
				prev, seen = s.time, true
			} else if m, ok := e.evalLast[t.Symbol]; ok {
				prev, seen = m.time, true
			}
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
	s := e.symbols[t.Symbol]
	if s == nil {
		if !strings.HasPrefix(t.Symbol, EvalPrefix) {
			return // a live symbol no rule reads any more: a tick on the way
		}
		s = e.symbol(t.Symbol)
	}
	if len(s.slots) == 0 {
		e.watchIdle(s)
	}
	m := t.minute()
	late := s.ticked && m.Before(s.minute)
	corrected := false
	for _, sr := range s.series {
		// A candle that closes feeds the indicators before rules run.
		corrected = sr.add(m, t.Price) || corrected
		if !s.eval && !late && sr.liveFrom == 0 { // the first live candle shows where the warm-up ends
			sr.liveFrom = m.Truncate(sr.d).UnixNano()
			e.checkGap(s, sr)
		}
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
// when there is some, and subscribes the live ones. A live series grows to
// what its indicators need; it never shrinks here, as Load sized it for all
// its rules before the first one is added.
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
		for _, spec := range r.Parsed.Indicators {
			if err := s.ensureSeries(spec.Interval).ensure(spec); err != nil {
				e.log.Error("indicator", "rule", r.ID, "symbol", name, "err", err)
			}
		}
		if s.eval {
			continue
		}
		live = append(live, name)
		for _, spec := range r.Parsed.Indicators {
			sr := s.series[spec.Interval]
			sr.resize(max(sr.keep, sr.need()))
		}
	}
	if len(live) > 0 {
		e.feed.Subscribe(live...)
	}
}

// warmLive asks for the warm-ups the series of the live symbols need.
func (e *Engine) warmLive(names []string) {
	for _, name := range names {
		if s := e.symbols[name]; s != nil && !s.eval {
			for interval, sr := range s.series {
				e.requestWarmUp(name, interval, sr)
			}
		}
	}
}

// symbol returns the state of a symbol, creating it. EVAL: symbols build
// candles for every interval from their first tick, so a rule added later
// reads indicators over all the ticks sent so far. One dropped before gets
// its last tick time back, with no price.
func (e *Engine) symbol(name string) *symbol {
	s := e.symbols[name]
	if s == nil {
		s = newSymbol(name)
		if s.eval {
			for _, interval := range condition.StreamIntervals() {
				s.ensureSeries(interval)
			}
			if m, ok := e.evalLast[name]; ok {
				s.time, s.minute = m.time, m.minute
				delete(e.evalLast, name)
			}
		}
		e.symbols[name] = s
	}
	return s
}

// requestWarmUp fetches the newest closed candles a live series keeps, off
// the loop, unless that many were asked already: once per process, and
// again when the series needs more. They arrive as a warmUp event.
// Meanwhile the indicators warm from live candles.
func (e *Engine) requestWarmUp(symbol, interval string, sr *series) {
	key := symbol + " " + interval
	if e.warming[key] >= sr.keep {
		return
	}
	e.warming[key] = sr.keep
	sr.fetching++
	go e.warmUp(e.scope(key), symbol, interval, sr.keep, false)
}

// refill asks for the warm-up of a series with a gap again, after wait
// (see refillDue).
func (e *Engine) refill(symbol, interval string, wait time.Duration) {
	ctx := e.scope(symbol + " " + interval)
	go func() {
		select {
		case <-time.After(wait):
			_ = e.send(ctx, refillDue{symbol: symbol, interval: interval})
		case <-ctx.Done():
		}
	}()
}

type warmScope struct {
	ctx    context.Context
	cancel context.CancelFunc
}

// scope returns the context of a series' warm-ups, making it first.
func (e *Engine) scope(key string) context.Context {
	sc, ok := e.warmScopes[key]
	if !ok {
		sc.ctx, sc.cancel = context.WithCancel(e.warmCtx)
		e.warmScopes[key] = sc
	}
	return sc.ctx
}

// forgetWarmUps stops the warm-ups of a series that goes: one still waiting
// for a slot or a credit spends nothing.
func (e *Engine) forgetWarmUps(key string) {
	delete(e.warming, key)
	if sc, ok := e.warmScopes[key]; ok {
		sc.cancel()
		delete(e.warmScopes, key)
	}
}

// warmUp fetches until it works, waiting longer after each failure. It stops
// if the API refuses the request (such as an unknown symbol), as asking again
// gets the same answer, and after maxWarmTries, so a broken pair spends a
// bounded number of credits. It stops at once when ctx ends: the series went.
// refill marks a warm-up asked again for a gap.
func (e *Engine) warmUp(ctx context.Context, symbol, interval string, n int, refill bool) {
	wait := e.warmRetry
	for try := 1; ; try++ {
		candles, err := e.fetchCandles(ctx, symbol, interval, n)
		switch {
		case err == nil:
			e.problems.Clear(symbol, historyTopic(interval))
			_ = e.send(ctx, warmUp{symbol: symbol, interval: interval, n: n, candles: candles, at: e.now(), refill: refill})
			return
		case ctx.Err() != nil:
			return
		case refill: // the gap check asks again on its own schedule, or gives up
			e.log.Warn("warm-up refill failed", "symbol", symbol, "interval", interval, "err", err)
			_ = e.send(ctx, warmUp{symbol: symbol, interval: interval, refill: true, failed: true})
			return
		case market.Rejected(err), try == maxWarmTries:
			e.log.Warn("warm-up gave up; indicators will warm from live candles", "symbol", symbol, "interval", interval, "tries", try, "err", err)
			e.problems.Set(symbol, historyTopic(interval), fmt.Sprintf(
				"no %s history: the warm-up gave up after %d tries (%v); its indicators are not ready until enough live candles close",
				interval, try, err))
			_ = e.send(ctx, warmUp{symbol: symbol, interval: interval, failed: true})
			return
		}
		e.log.Warn("warm-up failed; trying again", "symbol", symbol, "interval", interval, "in", wait, "err", err)
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return
		}
		wait = min(2*wait, maxWarmRetry)
	}
}

// fetchCandles gets the newest n closed candles, holding one of the warm-up
// slots.
func (e *Engine) fetchCandles(ctx context.Context, symbol, interval string, n int) ([]candle, error) {
	select {
	case e.warmSlots <- struct{}{}:
		defer func() { <-e.warmSlots }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if err := ctx.Err(); err != nil { // it went while this waited for the slot
		return nil, err
	}
	got, err := e.hist.TimeSeries(ctx, symbol, interval, n)
	if err != nil {
		return nil, err
	}
	candles := make([]candle, len(got))
	for i, c := range got {
		candles[i] = candle{start: c.Start.UnixNano(), close: c.Close}
	}
	return candles, nil
}

// batch collects what one loop turn changed.
type batch struct {
	alerts  []alert.Alert
	slots   []*slot
	symbols []*symbol
	waiters []*evalTicks
	series  []seriesKey // series dropped: their saved candles go
	dropped []dropped   // symbols dropped: their saved rows go
}

type seriesKey struct{ symbol, interval string }

func (b *batch) dropSeries(symbol, interval string) {
	b.series = append(b.series, seriesKey{symbol, interval})
}

// dropped is a symbol gone from memory. An EVAL: one keeps its last tick
// time.
type dropped struct {
	name string
	last *tickMark // nil: nothing is kept
}

// tickMark is when an EVAL: symbol last ticked.
type tickMark struct{ time, minute time.Time }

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
	if len(b.slots) > 0 || len(b.symbols) > 0 || len(b.alerts) > 0 || len(b.series) > 0 || len(b.dropped) > 0 {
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
	for _, d := range b.dropped {
		delete(e.prices, d.name)
	}
	for _, s := range b.symbols {
		s.dirty = false
		for _, sr := range s.series {
			sr.committed()
		}
		if s.ticked && !s.dropped {
			e.prices[s.name] = quote{price: s.price, at: s.time}
		}
	}
	e.pricesMu.Unlock()
	if len(b.alerts) > 0 {
		e.log.Info("alerts", "count", len(b.alerts))
	}
	// The arrays are reused, so clear them first: an old pointer there would
	// keep a dropped symbol and its candles, or an answered request and its
	// ticks, in memory.
	clear(b.slots)
	clear(b.symbols)
	clear(b.waiters)
	*b = batch{alerts: b.alerts[:0], slots: b.slots[:0], symbols: b.symbols[:0], waiters: b.waiters[:0]}
	return nil
}
