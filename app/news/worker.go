// Package news fires news rules: one alert for each new press release of a
// rule's symbols.
package news

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/bardrop/alert-engine/app/alert"
	"github.com/bardrop/alert-engine/app/condition"
	"github.com/bardrop/alert-engine/app/market"
	"github.com/bardrop/alert-engine/app/rule"
)

const (
	// pollEvery is how often a symbol is asked for new releases. Twelve Data
	// has no push for press releases, so the worker polls.
	pollEvery = time.Minute
	// passEvery is how often the worker looks for symbols due a poll.
	passEvery = 10 * time.Second
	// lookback is how far back a poll asks: a release that shows up in the
	// API late, or during downtime, still fires if it is younger than this.
	lookback = 24 * time.Hour
	// pageSize is the API's largest page, and maxPages caps one poll.
	pageSize = 10
	maxPages = 5
	// symbolPolls bounds the polls in flight.
	symbolPolls = 4
	// rejectedWait is how long a symbol the API refuses waits.
	rejectedWait = 30 * time.Minute
)

// Source lists press releases: *market.Client in the app.
type Source interface {
	PressReleases(ctx context.Context, symbol string, since time.Time, page, n int) ([]market.Release, error)
}

// Worker fires news rules. It asks for each symbol's press releases once per
// poll for all the rules on it. A rule fires for each release it has not seen
// that came out after the rule was made, and the alerts are stored with the
// releases seen in one transaction, so each fires exactly once.
type Worker struct {
	src    Source
	states *rule.StateStore
	log    *slog.Logger
	now    func() time.Time

	mu    sync.Mutex
	rules map[string]rule.Rule               // news rules by ID
	seen  map[rule.Pair]map[string]time.Time // release ID: release time, as stored
	due   map[string]time.Time               // next poll of each symbol

	problems rule.ProblemSet // what keeps news rules from working, for GET /rules
	readers  rule.Readers    // which symbols the rules read: a poll of one no rule reads stops
}

// pairState is the stored state of a rule on a symbol: the releases it has
// seen that a poll can still return.
type pairState struct {
	Seen map[string]time.Time `json:"seen"`
}

// NewWorker returns a Worker that reads from src and stores in db.
func NewWorker(src Source, db *sql.DB, log *slog.Logger) *Worker {
	return &Worker{
		src:    src,
		states: rule.NewStateStore(db),
		log:    log,
		now:    time.Now,
		rules:  map[string]rule.Rule{},
		seen:   map[rule.Pair]map[string]time.Time{},
		due:    map[string]time.Time{},
	}
}

// Load indexes the news rules among rules, with their stored state. Call it
// before Run.
func (w *Worker) Load(ctx context.Context, rules []rule.Rule) error {
	stored, err := w.states.Load(ctx)
	if err != nil {
		return err
	}
	for _, r := range rules {
		if r.Kind != condition.News {
			continue
		}
		if _, ok := w.rules[r.ID]; !ok {
			w.readers.Add(r)
		}
		w.rules[r.ID] = r
		for _, symbol := range r.Symbols {
			pair := rule.Pair{RuleID: r.ID, Symbol: symbol}
			raw, ok := stored[pair]
			if !ok {
				continue
			}
			var st pairState
			if err := json.Unmarshal(raw, &st); err != nil {
				return fmt.Errorf("rule_state %s/%s: %w", r.ID, symbol, err)
			}
			w.seen[pair] = st.Seen
		}
	}
	return nil
}

// RuleAdded indexes a news rule; its symbols are asked on the next pass.
func (w *Worker) RuleAdded(r rule.Rule) {
	if r.Kind != condition.News {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, ok := w.rules[r.ID]; !ok {
		w.readers.Add(r)
	}
	w.rules[r.ID] = r
}

// RuleRemoved stops a rule and drops its state. A poll of a symbol no rule
// reads any more stops before it spends.
func (w *Worker) RuleRemoved(r rule.Rule) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if old, ok := w.rules[r.ID]; ok {
		delete(w.rules, r.ID)
		w.readers.Remove(old)
	}
	for _, symbol := range r.Symbols {
		delete(w.seen, rule.Pair{RuleID: r.ID, Symbol: symbol})
	}
}

// Run polls the symbols that are due every passEvery, until ctx ends.
func (w *Worker) Run(ctx context.Context) error {
	t := time.NewTicker(passEvery)
	defer t.Stop()
	for {
		w.pass(ctx)
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// job is one symbol to poll, with its rules and what they have seen.
type job struct {
	symbol string
	rules  []rule.Rule
	seen   map[string]map[string]time.Time // by rule ID; read only
}

// pass polls the due symbols, a few at a time.
func (w *Worker) pass(ctx context.Context) {
	var g errgroup.Group
	g.SetLimit(symbolPolls)
	for _, j := range w.dueJobs(w.now()) {
		g.Go(func() error {
			w.poll(ctx, j)
			return nil
		})
	}
	_ = g.Wait()
}

// dueJobs returns the symbols due a poll at now, and forgets symbols no rule
// reads any more.
func (w *Worker) dueJobs(now time.Time) []job {
	w.mu.Lock()
	defer w.mu.Unlock()
	bySymbol := map[string][]rule.Rule{}
	for _, r := range w.rules {
		for _, symbol := range r.Symbols {
			bySymbol[symbol] = append(bySymbol[symbol], r)
		}
	}
	for symbol := range w.due {
		if _, ok := bySymbol[symbol]; !ok {
			delete(w.due, symbol)
			w.problems.Replace(symbol, nil)
		}
	}
	var jobs []job
	for symbol, rules := range bySymbol {
		if now.Before(w.due[symbol]) {
			continue
		}
		j := job{symbol: symbol, rules: rules, seen: map[string]map[string]time.Time{}}
		for _, r := range rules {
			j.seen[r.ID] = w.seen[rule.Pair{RuleID: r.ID, Symbol: symbol}]
		}
		jobs = append(jobs, j)
	}
	return jobs
}

// poll asks for the symbol's releases since the oldest of its rules was made
// (a day back at most) and fires each rule for the releases it has not seen.
func (w *Worker) poll(ctx context.Context, j job) {
	// The pass took its jobs when it began: a symbol whose rules all went
	// since is not asked.
	fetchCtx, done, ok := w.readers.Fetch(ctx, j.symbol)
	if !ok {
		return
	}
	defer done()
	start := w.now()
	oldest := j.rules[0].CreatedAt
	for _, r := range j.rules[1:] {
		oldest = minTime(oldest, r.CreatedAt)
	}
	since := maxTime(oldest, start.Add(-lookback))
	releases, capped, err := w.fetch(fetchCtx, j.symbol, since)
	if err != nil && fetchCtx.Err() != nil && ctx.Err() == nil {
		return // its last rule went during the poll: nothing to record
	}
	now := w.now()
	w.mu.Lock()
	w.due[j.symbol] = now.Add(wait(err))
	w.mu.Unlock()
	switch {
	case err != nil:
		if ctx.Err() == nil {
			w.log.Warn("press releases", "symbol", j.symbol, "error", err)
			w.problems.Set(j.symbol, newsTopic, pollReason(err))
		}
		return
	case capped:
		w.log.Warn("press releases past the last page were not read", "symbol", j.symbol, "since", since)
		w.problems.Set(j.symbol, newsTopic, cappedReason(since))
	default:
		w.problems.Clear(j.symbol, newsTopic)
	}
	slices.Reverse(releases) // oldest first, so alerts come in release order

	// A poll never returns a release older than since, so older seen ones can
	// go; anything older is also ignored, in case the API ever sends one.
	keepFrom := start.Add(-lookback - time.Hour)
	var updates []rule.StateUpdate
	next := map[string]map[string]time.Time{}
	for _, r := range j.rules {
		seen := map[string]time.Time{}
		for id, at := range j.seen[r.ID] {
			if !at.Before(keepFrom) {
				seen[id] = at
			}
		}
		changed := len(seen) != len(j.seen[r.ID])
		from := maxTime(r.CreatedAt, keepFrom)
		var alerts []alert.Alert
		for _, rel := range releases {
			if _, ok := seen[rel.ID]; ok || rel.Time.Before(from) {
				continue
			}
			seen[rel.ID] = rel.Time
			alerts = append(alerts, alert.Alert{
				ID:          r.ID + ":" + j.symbol + ":news:" + rel.ID,
				UserID:      r.UserID,
				RuleID:      r.ID,
				Symbol:      j.symbol,
				TriggeredAt: rel.Time,
				DetectedAt:  now,
				Values:      map[string]any{"title": rel.Title, "release_id": rel.ID},
			})
		}
		if !changed && len(alerts) == 0 {
			continue
		}
		updates = append(updates, rule.StateUpdate{RuleID: r.ID, State: pairState{Seen: seen}, Alerts: alerts})
		next[r.ID] = seen
	}
	if len(updates) == 0 {
		return
	}
	if err := w.states.Save(ctx, j.symbol, updates); err != nil {
		if ctx.Err() == nil {
			w.log.Error("news alerts", "symbol", j.symbol, "error", err)
		}
		return // the state stays as stored; the next poll tries again
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for id, seen := range next {
		if _, ok := w.rules[id]; ok { // not removed during the poll
			w.seen[rule.Pair{RuleID: id, Symbol: j.symbol}] = seen
		}
	}
}

// fetch reads pages, newest first, until a short page or maxPages. capped
// reports that the last page was full: older releases may not be read.
func (w *Worker) fetch(ctx context.Context, symbol string, since time.Time) (all []market.Release, capped bool, err error) {
	for page := 1; page <= maxPages; page++ {
		got, err := w.src.PressReleases(ctx, symbol, since, page, pageSize)
		if err != nil {
			return nil, false, err
		}
		all = append(all, got...)
		if len(got) < pageSize {
			return all, false, nil
		}
	}
	return all, true, nil
}

// wait is how long until the next poll after one that ended with err: a
// symbol the API refuses (a 4xx other than 429) waits longer.
func wait(err error) time.Duration {
	if market.Rejected(err) {
		return rejectedWait
	}
	return pollEvery
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}
