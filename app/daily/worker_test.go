package daily

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"maps"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/bardrop/alert-engine/app/alert"
	"github.com/bardrop/alert-engine/app/condition"
	"github.com/bardrop/alert-engine/app/market"
	"github.com/bardrop/alert-engine/app/rule"
	"github.com/bardrop/alert-engine/internal/db"
)

// testNow is a Saturday: the fixture's last closed AAPL candle is Friday
// 2026-12-11 (close 338.64999), and no newer one can close before Sunday.
var testNow = time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)

// countingSource counts the API calls by endpoint.
type countingSource struct {
	Source
	mu    sync.Mutex
	calls map[string]int
}

func (c *countingSource) count(endpoint string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls[endpoint]++
}

func (c *countingSource) TimeSeries(ctx context.Context, symbol, interval string, n int) ([]market.Candle, error) {
	c.count("time_series")
	return c.Source.TimeSeries(ctx, symbol, interval, n)
}

func (c *countingSource) Indicator(ctx context.Context, symbol, name, interval string, params map[string]string, n int) ([]market.Point, error) {
	c.count(name)
	return c.Source.Indicator(ctx, symbol, name, interval, params, n)
}

func (c *countingSource) Fundamentals(ctx context.Context, endpoint, symbol string) (any, error) {
	c.count(endpoint)
	return c.Source.Fundamentals(ctx, endpoint, symbol)
}

type workerHarness struct {
	t      *testing.T
	conn   *sql.DB
	rules  *rule.Service
	worker *Worker
	src    *countingSource
}

// newWorkerHarness boots a worker on the database at path, as the server does.
func newWorkerHarness(t *testing.T, path string) *workerHarness {
	t.Helper()
	conn, err := db.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	src := &countingSource{Source: loadFixture(t), calls: map[string]int{}}
	w := NewWorker(NewService(src), conn, slog.New(slog.DiscardHandler))
	w.now = func() time.Time { return testNow }
	rules := rule.NewService(rule.NewRepository(conn), w)
	all, err := rules.All(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Load(context.Background(), all); err != nil {
		t.Fatal(err)
	}
	return &workerHarness{t: t, conn: conn, rules: rules, worker: w, src: src}
}

// create adds a daily AAPL rule: earningsBeat and cmp must both hold.
func (h *workerHarness) create(name, cmp string) rule.Rule {
	h.t.Helper()
	body := `{"name":"` + name + `","symbols":["AAPL"],"condition":{"all":[` + earningsBeat + `,` + cmp + `]}}`
	r, err := h.rules.Create(context.Background(), "u1", []byte(body))
	if err != nil {
		h.t.Fatal(err)
	}
	return r
}

func (h *workerHarness) pass() {
	h.t.Helper()
	h.worker.pass(context.Background())
}

func (h *workerHarness) alerts() []alert.Alert {
	h.t.Helper()
	as, err := alert.NewRepository(h.conn).Since(context.Background(), "u1", time.Time{}, 1000)
	if err != nil {
		h.t.Fatal(err)
	}
	return as
}

// earningsBeat is true for AAPL (surprise 6.06%); its field makes a rule daily.
const earningsBeat = `{"left":{"field":"earnings.earnings.0.surprise_prc"},"op":"gt","right":{"value":0}}`

const priceAbove0 = `{"left":{"price":{}},"op":"gt","right":{"value":0}}`

const rsiAbove = `{"left":{"indicator":{"name":"rsi","interval":"1day","time_period":14}},"op":"gt","right":{"value":%d}}`

// failingSource fails the calls for one indicator name or fundamentals
// endpoint with err, as the API would; with err nil it passes them on.
type failingSource struct {
	Source
	name string
	err  error
}

func (f *failingSource) Indicator(ctx context.Context, symbol, name, interval string, params map[string]string, n int) ([]market.Point, error) {
	if name == f.name && f.err != nil {
		return nil, f.err
	}
	return f.Source.Indicator(ctx, symbol, name, interval, params, n)
}

func (f *failingSource) Fundamentals(ctx context.Context, endpoint, symbol string) (any, error) {
	if endpoint == f.name && f.err != nil {
		return nil, f.err
	}
	return f.Source.Fundamentals(ctx, endpoint, symbol)
}

// slowSource makes the time series call take d on the worker's clock.
type slowSource struct {
	Source
	clock *time.Time
	d     time.Duration
}

func (s *slowSource) TimeSeries(ctx context.Context, symbol, interval string, n int) ([]market.Candle, error) {
	*s.clock = s.clock.Add(s.d)
	return s.Source.TimeSeries(ctx, symbol, interval, n)
}

func TestWorkerFiresOnceOnTheLastClosedCandle(t *testing.T) {
	h := newWorkerHarness(t, filepath.Join(t.TempDir(), "w.db"))
	r := h.create("d", priceAbove0)
	h.pass()
	h.pass()
	as := h.alerts()
	if len(as) != 1 {
		t.Fatalf("alerts = %+v, want 1", as)
	}
	a := as[0]
	if a.ID != r.ID+":AAPL:2026-12-11" || !a.TriggeredAt.Equal(time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)) || !a.DetectedAt.Equal(testNow) {
		t.Fatalf("alert = %+v, want the 2026-12-11 candle detected at %v", a, testNow)
	}
	if a.Values["price"] != 338.64999 || a.Values["earnings.earnings.0.surprise_prc"] != 6.06 {
		t.Fatalf("values = %v", a.Values)
	}
}

// detected_at is when the data arrived, not when the fetch began.
func TestWorkerDetectedAtIsAfterTheFetch(t *testing.T) {
	h := newWorkerHarness(t, filepath.Join(t.TempDir(), "w.db"))
	clock := testNow
	h.worker.now = func() time.Time { return clock }
	h.src.Source = &slowSource{Source: h.src.Source, clock: &clock, d: 2 * time.Second}
	h.create("d", priceAbove0)
	h.pass()
	as := h.alerts()
	if want := testNow.Add(2 * time.Second); len(as) != 1 || !as[0].DetectedAt.Equal(want) {
		t.Fatalf("alerts = %+v, want one detected at %v, after the fetch", as, want)
	}
}

func TestWorkerNewRuleCrossesOnlyOnTheLastCandle(t *testing.T) {
	h := newWorkerHarness(t, filepath.Join(t.TempDir(), "w.db"))
	// AAPL closed 341.43 on 2026-12-10 and 338.65 on 2026-12-11.
	r := h.create("crossed", `{"left":{"price":{}},"op":"crosses_below","right":{"value":340}}`)
	h.create("never", `{"left":{"price":{}},"op":"crosses_above","right":{"value":1}}`)
	h.pass()
	as := h.alerts()
	if len(as) != 1 || as[0].ID != r.ID+":AAPL:2026-12-11" {
		t.Fatalf("alerts = %+v, want only the cross below 340 on 2026-12-11", as)
	}
}

func TestWorkerCatchesUpDayByDayAfterRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "w.db")
	h := newWorkerHarness(t, path)
	r := h.create("d", priceAbove0)
	// The worker last evaluated 2026-12-08, when the condition was false.
	if err := h.worker.states.Save(context.Background(), "AAPL", []rule.StateUpdate{{RuleID: r.ID, State: condition.State{LastDate: "2026-12-08"}}}); err != nil {
		t.Fatal(err)
	}
	h2 := newWorkerHarness(t, path)
	h2.pass()
	as := h2.alerts()
	if len(as) != 1 || as[0].ID != r.ID+":AAPL:2026-12-09" {
		t.Fatalf("alerts = %+v, want one for 2026-12-09, the first candle after the stored state", as)
	}
}

func TestWorkerRestartDoesNotRepeat(t *testing.T) {
	path := filepath.Join(t.TempDir(), "w.db")
	h := newWorkerHarness(t, path)
	h.create("d", priceAbove0)
	h.pass()
	h2 := newWorkerHarness(t, path)
	h2.pass()
	if n := len(h2.alerts()); n != 1 {
		t.Fatalf("alerts after restart = %d, want 1", n)
	}
}

func TestWorkerFetchesEachSymbolOnceForAllRules(t *testing.T) {
	h := newWorkerHarness(t, filepath.Join(t.TempDir(), "w.db"))
	h.create("a", fmt.Sprintf(rsiAbove, 0))
	h.pass()
	h.create("b", fmt.Sprintf(rsiAbove, 10))
	h.pass()
	want := map[string]int{"time_series": 1, "rsi": 1, "earnings": 1}
	if !maps.Equal(h.src.calls, want) {
		t.Fatalf("API calls = %v, want %v: the second rule reads what the worker holds", h.src.calls, want)
	}
	if n := len(h.alerts()); n != 2 {
		t.Fatalf("alerts = %d, want 2", n)
	}

	// Past the next possible close, the worker fetches again.
	h.worker.now = func() time.Time { return testNow.Add(24 * time.Hour) }
	h.pass()
	if n := h.src.calls["time_series"]; n != 2 {
		t.Fatalf("time_series calls = %d, want 2", n)
	}
	if n := len(h.alerts()); n != 2 {
		t.Fatalf("alerts = %d, want still 2: no new candle", n)
	}
}

// An indicator the API refuses, such as an unknown name, leaves only the
// rules that read it without data: the symbol's other rules still fire, and
// the refused indicator is not asked for again on every pass.
func TestWorkerRefusedIndicatorMutesOnlyItsRules(t *testing.T) {
	h := newWorkerHarness(t, filepath.Join(t.TempDir(), "w.db"))
	h.src.Source = &failingSource{Source: h.src.Source, name: "willr", err: &market.APIError{Code: 400, Message: "invalid indicator"}}
	h.create("bad", `{"left":{"indicator":{"name":"willr","interval":"1day"}},"op":"gt","right":{"value":0}}`)
	good := h.create("good", fmt.Sprintf(rsiAbove, 0))
	h.pass()
	h.pass()
	as := h.alerts()
	if len(as) != 1 || as[0].ID != good.ID+":AAPL:2026-12-11" {
		t.Fatalf("alerts = %+v, want only the good rule's, on 2026-12-11", as)
	}
	want := map[string]int{"time_series": 1, "willr": 1, "rsi": 1, "earnings": 1}
	if !maps.Equal(h.src.calls, want) {
		t.Fatalf("API calls = %v, want %v: a refused indicator counts as held", h.src.calls, want)
	}
}

// A 429 or a server error is not a refusal: the load fails, and the next
// pass fetches again, so no rule misses its candle.
func TestWorkerRetriesAfterATransientError(t *testing.T) {
	tests := []struct {
		name  string
		fails string // the indicator or endpoint that fails
		err   error
	}{
		{"indicator 500", "rsi", &market.APIError{Code: 500, Message: "internal error"}},
		{"indicator 429", "rsi", &market.APIError{Code: 429, Message: "out of credits"}},
		{"fundamentals 500", "earnings", &market.APIError{Code: 500, Message: "internal error"}},
		{"fundamentals 429", "earnings", &market.APIError{Code: 429, Message: "out of credits"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newWorkerHarness(t, filepath.Join(t.TempDir(), "w.db"))
			f := &failingSource{Source: h.src.Source, name: tt.fails, err: tt.err}
			h.src.Source = f
			r := h.create("d", fmt.Sprintf(rsiAbove, 0))
			h.pass()
			if n := len(h.alerts()); n != 0 {
				t.Fatalf("alerts = %d, want 0 while the API fails", n)
			}
			f.err = nil
			h.pass()
			if as := h.alerts(); len(as) != 1 || as[0].ID != r.ID+":AAPL:2026-12-11" {
				t.Fatalf("alerts = %+v, want the 2026-12-11 candle once the API answers", as)
			}
		})
	}
}

func TestWorkerSkipsDeletedRules(t *testing.T) {
	h := newWorkerHarness(t, filepath.Join(t.TempDir(), "w.db"))
	r := h.create("d", priceAbove0)
	if err := h.rules.Delete(context.Background(), "u1", r.ID); err != nil {
		t.Fatal(err)
	}
	h.pass()
	if n := len(h.alerts()); n != 0 {
		t.Fatalf("alerts = %d, want 0", n)
	}
	var states int
	if err := h.conn.QueryRow(`SELECT COUNT(*) FROM rule_state`).Scan(&states); err != nil || states != 0 {
		t.Fatalf("rule_state rows = %d (%v), want 0", states, err)
	}
}

func TestNextClose(t *testing.T) {
	day := func(start time.Time) *series { return &series{candles: []market.Candle{{Start: start}}} }
	nyFriday := time.Date(2026, 12, 11, 5, 0, 0, 0, time.UTC) // 00:00 in New York
	tests := []struct {
		name string
		d    *series
		now  time.Time
		want time.Time
	}{
		{"crypto: the next day's candle", day(time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)), testNow,
			time.Date(2026, 12, 13, 1, 15, 0, 0, time.UTC)},
		{"stock on a weekend: a day later", day(nyFriday), time.Date(2026, 12, 13, 7, 0, 0, 0, time.UTC),
			time.Date(2026, 12, 14, 6, 15, 0, 0, time.UTC)},
		{"no data", &series{}, testNow, testNow.Add(noDataRetry)},
	}
	for _, tt := range tests {
		if got := nextClose(tt.d, tt.now); !got.Equal(tt.want) {
			t.Errorf("%s: nextClose = %v, want %v", tt.name, got, tt.want)
		}
	}
}

// The worker fetches a new candle late enough that a cached reply, which may be
// market.CacheTTL old, was sent after the candle closed. Else the reply has no
// new candle, and the worker waits a day as if it were a holiday. The tightest
// case is the week US clocks fall back (Sunday 1 Nov 2026): the due time still
// counts from Friday's candle, which opened in summer time.
func TestDueLeavesRoomForTheCache(t *testing.T) {
	ny, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	friday := time.Date(2026, 10, 30, 0, 0, 0, 0, ny)
	d := &series{candles: []market.Candle{{Start: friday.UTC()}}}
	mondayClose := time.Date(2026, 11, 3, 0, 0, 0, 0, ny) // Monday's candle closes at Tuesday's midnight
	due := nextClose(d, mondayClose.Add(-time.Hour))
	if sent := due.Add(-market.CacheTTL); !sent.After(mondayClose) {
		t.Errorf("due %v: a reply cached at %v was sent before Monday's candle closed at %v",
			due.In(ny), sent.In(ny), mondayClose)
	}
}

// blockingSource holds each time series call until its context ends, as a
// call waiting for a credit does.
type blockingSource struct {
	Source
	waiting chan struct{} // gets a value when a call starts waiting
	release chan struct{} // closed when the test ends
}

func (b *blockingSource) TimeSeries(ctx context.Context, symbol, interval string, n int) ([]market.Candle, error) {
	b.waiting <- struct{}{}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-b.release:
		return nil, context.Canceled
	}
}

// A rule deleted after a pass began is not paid for: the pass checks its
// symbol against the rules right before it fetches.
func TestWorkerSkipsASymbolWhoseRulesWentDuringAPass(t *testing.T) {
	h := newWorkerHarness(t, filepath.Join(t.TempDir(), "w.db"))
	r := h.create("d", priceAbove0)
	taken := h.worker.bySymbol()
	if err := h.rules.Delete(context.Background(), "u1", r.ID); err != nil {
		t.Fatal(err)
	}
	h.worker.check(context.Background(), "AAPL", h.worker.entry("AAPL"), taken["AAPL"])
	h.src.mu.Lock()
	defer h.src.mu.Unlock()
	if len(h.src.calls) != 0 {
		t.Fatalf("calls %v, want none: no rule reads AAPL any more", h.src.calls)
	}
}

// A fetch waiting for a credit stops when the last rule on its symbol goes,
// and leaves no problem behind.
func TestWorkerStopsAFetchWhenItsLastRuleGoes(t *testing.T) {
	h := newWorkerHarness(t, filepath.Join(t.TempDir(), "w.db"))
	src := &blockingSource{Source: loadFixture(t), waiting: make(chan struct{}, 1), release: make(chan struct{})}
	t.Cleanup(func() { close(src.release) })
	h.worker.svc = NewService(src)
	r := h.create("d", priceAbove0)
	passed := make(chan struct{})
	go func() {
		h.worker.pass(context.Background())
		close(passed)
	}()
	<-src.waiting
	if err := h.rules.Delete(context.Background(), "u1", r.ID); err != nil {
		t.Fatal(err)
	}
	select {
	case <-passed:
	case <-time.After(2 * time.Second):
		t.Fatal("the fetch for AAPL goes on after its last rule went")
	}
	if ps := h.worker.Problems(r); len(ps) != 0 {
		t.Fatalf("problems %+v, want none: AAPL was dropped, not broken", ps)
	}
}

// An indicator only a deleted rule read is not paid for; the symbol's other
// rules are still checked.
func TestWorkerDoesNotFetchWhatOnlyADeletedRuleRead(t *testing.T) {
	h := newWorkerHarness(t, filepath.Join(t.TempDir(), "w.db"))
	gone := h.create("a", fmt.Sprintf(rsiAbove, 0))
	h.create("b", priceAbove0)
	taken := h.worker.bySymbol()
	if err := h.rules.Delete(context.Background(), "u1", gone.ID); err != nil {
		t.Fatal(err)
	}
	h.worker.check(context.Background(), "AAPL", h.worker.entry("AAPL"), taken["AAPL"])
	want := map[string]int{"time_series": 1, "earnings": 1}
	h.src.mu.Lock()
	defer h.src.mu.Unlock()
	if !maps.Equal(h.src.calls, want) {
		t.Fatalf("API calls = %v, want %v: only the deleted rule read rsi", h.src.calls, want)
	}
}
