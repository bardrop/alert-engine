package daily

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sort"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/bardrop/alert-engine/app/alert"
	"github.com/bardrop/alert-engine/app/condition"
	"github.com/bardrop/alert-engine/app/market"
	"github.com/bardrop/alert-engine/app/rule"
)

const (
	// passEvery is how often the worker looks for newly closed candles. A
	// new rule wakes it at once.
	passEvery = 5 * time.Minute
	// catchUp is how many candles before the last one the worker fetches,
	// to catch up after downtime. catchUp+1 is the market client's smallest
	// history size, so a backtest of up to 30 days reuses what it fetched.
	catchUp = 30
	// closeMargin is how long after a candle's expected close the worker
	// fetches it: an hour for a daylight saving shift, plus the age a cached
	// reply may have, so the reply it reads was sent after the close (else it
	// has no new candle, and the worker waits a day), plus 5 minutes spare.
	closeMargin = time.Hour + market.CacheTTL + 5*time.Minute
	// maxDataAge is how old held data, fundamentals included, may get.
	maxDataAge = 24 * time.Hour
	// noDataRetry is how long to wait on a symbol the API has no data for.
	noDataRetry = 6 * time.Hour
)

// Worker fires live daily rules. For each symbol with daily rules it holds
// the last closed daily candles and what the rules read, fetched once for
// all of them, and fetches again only when a new candle may have closed, the
// data is a day old, or a new rule reads something not held yet. It steps
// every rule over each new candle, oldest first, and stores the alerts with
// the rule's state in one transaction, so each fires exactly once.
type Worker struct {
	svc    *Service
	states *rule.StateStore
	log    *slog.Logger
	now    func() time.Time
	wake   chan struct{}

	mu    sync.Mutex
	rules map[string]rule.Rule // daily rules by ID

	// symbols is touched only by Run, and during a pass each entry only by
	// the goroutine checking its symbol.
	symbols map[string]*symbolData

	problems rule.ProblemSet // what keeps daily rules from working, for GET /rules
	readers  rule.Readers    // which symbols the rules read: a fetch for one no rule reads stops
}

// symbolData is what the worker holds for one symbol.
type symbolData struct {
	data    *series
	fetched time.Time
	due     time.Time                  // a new candle may have closed by then
	wait    time.Time                  // after a failed fetch, no new try before then
	states  map[string]condition.State // by rule ID, as stored
}

// NewWorker returns a Worker reading market data through svc and storing in db.
func NewWorker(svc *Service, db *sql.DB, log *slog.Logger) *Worker {
	return &Worker{
		svc:     svc,
		states:  rule.NewStateStore(db),
		log:     log,
		now:     time.Now,
		wake:    make(chan struct{}, 1),
		rules:   map[string]rule.Rule{},
		symbols: map[string]*symbolData{},
	}
}

// Load indexes the daily rules among rules, with their stored state. Call it
// before Run.
func (w *Worker) Load(ctx context.Context, rules []rule.Rule) error {
	stored, err := w.states.Load(ctx)
	if err != nil {
		return err
	}
	for _, r := range rules {
		if r.Kind != condition.Daily {
			continue
		}
		if _, ok := w.rules[r.ID]; !ok {
			w.readers.Add(r)
		}
		w.rules[r.ID] = r
		for _, symbol := range r.Symbols {
			raw, ok := stored[rule.Pair{RuleID: r.ID, Symbol: symbol}]
			if !ok {
				continue
			}
			var st condition.State
			if err := json.Unmarshal(raw, &st); err != nil {
				return fmt.Errorf("rule_state %s/%s: %w", r.ID, symbol, err)
			}
			w.entry(symbol).states[r.ID] = st
		}
	}
	return nil
}

// RuleAdded indexes a daily rule and wakes the worker to evaluate it.
func (w *Worker) RuleAdded(r rule.Rule) {
	if r.Kind != condition.Daily {
		return
	}
	w.mu.Lock()
	if _, ok := w.rules[r.ID]; !ok {
		w.readers.Add(r)
	}
	w.rules[r.ID] = r
	w.mu.Unlock()
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// RuleRemoved stops evaluating a rule. A fetch for a symbol no rule reads
// any more stops before it spends.
func (w *Worker) RuleRemoved(r rule.Rule) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if old, ok := w.rules[r.ID]; ok {
		delete(w.rules, r.ID)
		w.readers.Remove(old)
	}
}

// current keeps the rules not removed since the pass began.
func (w *Worker) current(rules []rule.Rule) []rule.Rule {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(rules), func(r rule.Rule) bool {
		_, ok := w.rules[r.ID]
		return !ok
	})
}

// Run checks the symbols every passEvery and whenever a rule is added, until
// ctx ends.
func (w *Worker) Run(ctx context.Context) error {
	t := time.NewTicker(passEvery)
	defer t.Stop()
	for {
		w.pass(ctx)
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		case <-w.wake:
		}
	}
}

// pass checks every symbol that has daily rules, a few at a time.
func (w *Worker) pass(ctx context.Context) {
	bySymbol := w.bySymbol()
	for symbol := range w.symbols {
		if _, ok := bySymbol[symbol]; !ok {
			delete(w.symbols, symbol) // no rule reads it any more
			w.problems.Replace(symbol, nil)
		}
	}
	var g errgroup.Group
	g.SetLimit(symbolFetches)
	for symbol, rules := range bySymbol {
		e := w.entry(symbol)
		g.Go(func() error {
			w.check(ctx, symbol, e, rules)
			return nil
		})
	}
	_ = g.Wait()
}

func (w *Worker) bySymbol() map[string][]rule.Rule {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := map[string][]rule.Rule{}
	for _, r := range w.rules {
		for _, symbol := range r.Symbols {
			out[symbol] = append(out[symbol], r)
		}
	}
	return out
}

func (w *Worker) entry(symbol string) *symbolData {
	e, ok := w.symbols[symbol]
	if !ok {
		e = &symbolData{states: map[string]condition.State{}}
		w.symbols[symbol] = e
	}
	return e
}

// check brings the rules of one symbol up to date with its closed candles.
func (w *Worker) check(ctx context.Context, symbol string, e *symbolData, rules []rule.Rule) {
	// The pass took its rules when it began: the ones deleted since are
	// neither fetched nor checked.
	fetchCtx, done, ok := w.readers.Fetch(ctx, symbol)
	if !ok {
		return
	}
	defer done()
	if rules = w.current(rules); len(rules) == 0 {
		return
	}
	now := w.now()
	specs, fields := needs(rules)
	if e.stale(now, specs, fields) {
		if now.Before(e.wait) {
			return
		}
		d, err := w.svc.load(fetchCtx, symbol, catchUp+1, specs, fields)
		if err != nil && fetchCtx.Err() != nil && ctx.Err() == nil {
			return // its last rule went during the fetch
		}
		if err != nil {
			wait := retryAfter(err)
			e.wait = now.Add(wait)
			if ctx.Err() == nil {
				w.log.Warn("daily data", "symbol", symbol, "error", err)
				w.problems.Set(symbol, dataTopic, dataReason(err, wait))
			}
			return
		}
		for _, err := range d.rejected {
			w.log.Warn("daily indicator refused: its rules see no data", "symbol", symbol, "error", err)
		}
		w.problems.Replace(symbol, d.problems)
		e.data, e.fetched, e.due = d, now, nextClose(d, now)
	}
	detected := w.now() // after the data arrived, which can take a while
	var updates []rule.StateUpdate
	next := map[string]condition.State{}
	for _, r := range rules {
		before := e.states[r.ID]
		st := before
		st.Prev = slices.Clone(before.Prev)
		hits := advance(r.Parsed, symbol, e.data, &st)
		if st.LastDate == before.LastDate {
			continue // no new candle for this rule
		}
		u := rule.StateUpdate{RuleID: r.ID, State: st}
		for _, h := range hits {
			u.Alerts = append(u.Alerts, alert.Alert{
				ID:          r.ID + ":" + symbol + ":" + h.Date,
				UserID:      r.UserID,
				RuleID:      r.ID,
				Symbol:      symbol,
				TriggeredAt: candleTime(h.Date),
				DetectedAt:  detected,
				Values:      alert.Numbers(h.Values),
			})
		}
		updates = append(updates, u)
		next[r.ID] = st
	}
	if len(updates) == 0 {
		return
	}
	if err := w.states.Save(ctx, symbol, updates); err != nil {
		if ctx.Err() == nil {
			w.log.Error("daily alerts", "symbol", symbol, "error", err)
		}
		return // states stay as stored; the next pass tries again
	}
	maps.Copy(e.states, next)
}

// stale reports whether the symbol's data must be fetched: none yet, a new
// candle may have closed, it is a day old, or a rule reads something it lacks.
func (e *symbolData) stale(now time.Time, specs []condition.IndicatorSpec, fields []string) bool {
	if e.data == nil || !now.Before(e.due) || now.Sub(e.fetched) >= maxDataAge {
		return true
	}
	for _, s := range specs {
		if _, ok := e.data.indicators[s.Key()]; !ok {
			return true
		}
	}
	for endpoint := range byEndpoint(fields) {
		if _, ok := e.data.docs[endpoint]; !ok {
			return true
		}
	}
	return false
}

// needs returns what rules read, each indicator once.
func needs(rules []rule.Rule) ([]condition.IndicatorSpec, []string) {
	var specs []condition.IndicatorSpec
	var fields []string
	seen := map[string]bool{}
	for _, r := range rules {
		for _, s := range r.Parsed.Indicators {
			if k := s.Key(); !seen[k] {
				seen[k] = true
				specs = append(specs, s)
			}
		}
		fields = append(fields, r.Parsed.Fields...)
	}
	return specs, fields
}

// advance steps st over the candles after st.LastDate and returns the
// firings. A pair seen for the first time starts at the last closed candle:
// the candle before only sets what a cross compares against, and the
// condition counts as false before, so a condition already true fires once.
func advance(c *condition.Condition, symbol string, d *series, st *condition.State) []Hit {
	last := len(d.candles) - 1
	if last < 0 {
		return nil
	}
	if st.LastDate == "" {
		if last > 0 {
			c.Step(dayEnv{d, last - 1}, st)
		}
		st.Last = false
		return stepFrom(c, symbol, d, st, last)
	}
	from := sort.Search(len(d.candles), func(i int) bool { return d.candles[i].Date > st.LastDate })
	return stepFrom(c, symbol, d, st, from)
}

// nextClose returns when the symbol's next daily candle may have closed. A
// daily candle closes a day after it opens, at midnight in the exchange time
// zone; a day without a candle (a weekend) moves the check a day on.
func nextClose(d *series, now time.Time) time.Time {
	if len(d.candles) == 0 {
		return now.Add(noDataRetry)
	}
	t := d.candles[len(d.candles)-1].Start.Add(48*time.Hour + closeMargin)
	for !t.After(now) {
		t = t.Add(24 * time.Hour)
	}
	return t
}

// retryAfter is how long to wait after a failed fetch: a symbol the API
// refuses waits for hours, anything else is tried on the next pass.
func retryAfter(err error) time.Duration {
	if market.Rejected(err) {
		return noDataRetry
	}
	return 0
}

// candleTime is a daily candle's triggered_at: its date at 00:00 UTC.
func candleTime(date string) time.Time {
	t, _ := time.Parse(time.DateOnly, date) // dates come from the API in this layout
	return t
}
