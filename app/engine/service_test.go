package engine

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bardrop/alert-engine/app/alert"
	"github.com/bardrop/alert-engine/app/rule"
	"github.com/bardrop/alert-engine/internal/db"
)

type fakeFeed struct {
	mu     sync.Mutex
	subs   []string
	unsubs []string
}

func (f *fakeFeed) Unsubscribe(symbols ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.unsubs = append(f.unsubs, symbols...)
}

func (f *fakeFeed) unsubscribed() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.unsubs)
}

func (f *fakeFeed) Subscribe(symbols ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.subs = append(f.subs, symbols...)
}

func (f *fakeFeed) subscribed() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.subs)
}

// harness is one engine process over a database file; restart() simulates a
// kill and a fresh boot on the same file.
type harness struct {
	t      *testing.T
	path   string
	conn   *sql.DB
	eng    *Engine
	feed   *fakeFeed
	hist   *fakeHistory
	rules  *rule.Service
	alerts *alert.Repository
	stop   func()

	clock    *fakeClock
	gaveBack atomic.Int32 // calls of the engine's freeOS
	logs     *logBuffer   // what the engine logged, as JSON lines
	tunes    []func(e *Engine)
}

// newHarness boots an engine; tunes change it before it loads.
func newHarness(t *testing.T, tunes ...func(e *Engine)) *harness {
	h := &harness{t: t, path: filepath.Join(t.TempDir(), "engine.db"), hist: &fakeHistory{}, clock: &fakeClock{}, logs: &logBuffer{}, tunes: tunes}
	h.boot()
	t.Cleanup(h.shutdown)
	return h
}

// fakeClock is the wall clock until a test sets it.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.t.IsZero() {
		return time.Now()
	}
	return c.t
}

func (c *fakeClock) set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = t
}

// logBuffer collects log output from any goroutine.
type logBuffer struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// probe runs in the loop, in order with the other events: tests read and
// drive the loop's state with it.
type probe func(e *Engine, b *batch)

func (p probe) apply(e *Engine, b *batch) { p(e, b) }

// inLoop runs f in the loop and returns once its batch is committed.
func (h *harness) inLoop(f func(e *Engine, b *batch)) {
	h.t.Helper()
	if err := h.eng.send(context.Background(), probe(f)); err != nil {
		h.t.Fatal(err)
	}
	h.sync()
}

func (h *harness) boot() {
	h.t.Helper()
	conn, err := db.Open(h.path)
	if err != nil {
		h.t.Fatal(err)
	}
	h.conn = conn
	h.feed = &fakeFeed{}
	h.eng = New(conn, h.feed, h.hist, slog.New(slog.NewJSONHandler(h.logs, nil)))
	h.eng.now = h.clock.now
	h.eng.freeOS = func() { h.gaveBack.Add(1) }
	for _, tune := range h.tunes {
		tune(h.eng)
	}
	h.rules = rule.NewService(rule.NewRepository(conn), h.eng)
	h.alerts = alert.NewRepository(conn)
	all, err := h.rules.All(context.Background())
	if err != nil {
		h.t.Fatal(err)
	}
	if err := h.eng.Load(context.Background(), all); err != nil {
		h.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- h.eng.Run(ctx) }()
	h.stop = func() {
		cancel()
		if err := <-done; err != nil {
			h.t.Errorf("engine stopped with %v", err)
		}
		_ = h.conn.Close()
	}
}

func (h *harness) shutdown() {
	if h.stop != nil {
		h.stop()
		h.stop = nil
	}
}

func (h *harness) restart() {
	h.shutdown()
	h.boot()
}

func (h *harness) rule(user, body string) rule.Rule {
	h.t.Helper()
	r, err := h.rules.Create(context.Background(), user, []byte(body))
	if err != nil {
		h.t.Fatal(err)
	}
	return r
}

func (h *harness) eval(ticks ...Tick) error {
	h.t.Helper()
	n, err := h.eng.Eval(context.Background(), ticks)
	if err == nil && n != len(ticks) {
		h.t.Fatalf("accepted %d, want %d", n, len(ticks))
	}
	return err
}

func (h *harness) mustEval(ticks ...Tick) {
	h.t.Helper()
	if err := h.eval(ticks...); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) alertsOf(user string) []alert.Alert {
	h.t.Helper()
	as, err := h.alerts.Since(context.Background(), user, time.Time{}, 1000)
	if err != nil {
		h.t.Fatal(err)
	}
	return as
}

var t0 = time.Date(2026, 12, 12, 15, 0, 0, 120_000_000, time.UTC)

func tick(sym string, price float64, offset time.Duration) Tick {
	return Tick{Symbol: sym, Price: price, Time: t0.Add(offset)}
}

const gtZero = `{"name":"gt0","symbols":["EVAL:A"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":0}}}`

func TestEvalFiresOnce(t *testing.T) {
	h := newHarness(t)
	r := h.rule("u1", gtZero)
	h.mustEval(tick("EVAL:A", 1, 0), tick("EVAL:A", 2, time.Second), tick("EVAL:A", 3, 2*time.Second))

	as := h.alertsOf("u1")
	if len(as) != 1 {
		t.Fatalf("alerts = %d, want 1", len(as))
	}
	a := as[0]
	if a.ID != r.ID+":EVAL:A:1" || a.RuleID != r.ID || a.Symbol != "EVAL:A" || !a.TriggeredAt.Equal(t0) || a.Values["price"] != 1.0 {
		t.Fatalf("alert = %+v", a)
	}
}

func TestEvalAllOrNothing(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", gtZero)
	err := h.eval(tick("EVAL:A", 1, 0), tick("EVAL:A", 2, -time.Millisecond))
	var verr *ValidationError
	if !errors.As(err, &verr) || !strings.Contains(err.Error(), "ticks[1]: EVAL:A timestamp") {
		t.Fatalf("err = %v, want a ValidationError about ticks[1]", err)
	}
	if n := len(h.alertsOf("u1")); n != 0 {
		t.Fatalf("alerts = %d, want 0: the request is all or nothing", n)
	}
	// Nothing from the rejected request was applied, so an earlier time is fine.
	h.mustEval(tick("EVAL:A", 1, -time.Second))
}

func TestEvalRejectsLiveSymbols(t *testing.T) {
	h := newHarness(t)
	err := h.eval(tick("BTC/USD", 1, 0))
	var verr *ValidationError
	if !errors.As(err, &verr) || !strings.Contains(err.Error(), `ticks[0]: symbol "BTC/USD"`) {
		t.Fatalf("err = %v", err)
	}
}

// Review Focus 3: order is checked against earlier requests, also after a restart.
func TestEvalOrderAcrossRequestsAndRestart(t *testing.T) {
	h := newHarness(t)
	h.mustEval(tick("EVAL:A", 1, time.Second))
	if err := h.eval(tick("EVAL:A", 1, 0)); err == nil {
		t.Fatal("a tick before the previous request's tick must be rejected")
	}
	h.mustEval(tick("EVAL:A", 1, time.Second)) // equal time is in order
	h.restart()
	if err := h.eval(tick("EVAL:A", 1, 0)); err == nil {
		t.Fatal("after a restart, the saved last tick time must still apply")
	}
}

// Review Focus 2: ticks carry second-resolution times, so two firings can
// share a timestamp; each still gets its own alert.
func TestSameSecondTwoFirings(t *testing.T) {
	h := newHarness(t)
	r := h.rule("u1", `{"name":"gt1","symbols":["EVAL:A"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`)
	h.mustEval(tick("EVAL:A", 2, 0), tick("EVAL:A", 0, 0), tick("EVAL:A", 2, 0))
	as := h.alertsOf("u1")
	if len(as) != 2 || as[0].ID == as[1].ID || as[1].ID != r.ID+":EVAL:A:2" {
		t.Fatalf("alerts = %+v, want 2 with distinct ids", as)
	}
}

func TestTickChecksOnlyOwnSymbol(t *testing.T) {
	h := newHarness(t)
	r := h.rule("u1", `{"name":"b","symbols":["EVAL:B"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":0}}}`)
	h.mustEval(tick("EVAL:A", 1, 0))
	var n int
	if err := h.conn.QueryRow(`SELECT COUNT(*) FROM rule_state WHERE rule_id = ?`, r.ID).Scan(&n); err != nil || n != 0 {
		t.Fatalf("rule on EVAL:B has %d state rows after a tick on EVAL:A (err %v)", n, err)
	}
}

func TestRuleRemovedStopsAlerts(t *testing.T) {
	h := newHarness(t)
	r := h.rule("u1", gtZero)
	h.mustEval(tick("EVAL:A", 1, 0))
	if err := h.rules.Delete(context.Background(), "u1", r.ID); err != nil {
		t.Fatal(err)
	}
	h.mustEval(tick("EVAL:A", -1, time.Second), tick("EVAL:A", 1, 2*time.Second))
	if n := len(h.alertsOf("u1")); n != 1 {
		t.Fatalf("alerts = %d, want 1: a deleted rule must not fire", n)
	}
}

// Level 3: a firing is never repeated after a restart.
func TestRestartDoesNotRepeat(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", gtZero)
	h.mustEval(tick("EVAL:A", 1, 0))
	h.restart()
	h.mustEval(tick("EVAL:A", 2, time.Second))
	if n := len(h.alertsOf("u1")); n != 1 {
		t.Fatalf("alerts = %d, want 1 after a restart", n)
	}
	// It re-arms and fires again with the next id.
	h.mustEval(tick("EVAL:A", -1, 2*time.Second), tick("EVAL:A", 1, 3*time.Second))
	as := h.alertsOf("u1")
	if len(as) != 2 || !strings.HasSuffix(as[1].ID, ":2") {
		t.Fatalf("alerts = %+v", as)
	}
}

func TestCrossStateSurvivesRestart(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", `{"name":"x","symbols":["EVAL:A"],"condition":{"left":{"price":{}},"op":"crosses_above","right":{"value":10}}}`)
	h.mustEval(tick("EVAL:A", 9, 0))
	h.restart()
	h.mustEval(tick("EVAL:A", 11, time.Second))
	if n := len(h.alertsOf("u1")); n != 1 {
		t.Fatalf("alerts = %d, want 1: the previous tick from before the restart counts", n)
	}
}

func TestLastPriceIsTheCommittedTickAndSurvivesRestart(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", gtZero)
	if _, _, ok := h.eng.LastPrice("EVAL:A"); ok {
		t.Fatal("LastPrice is set before any tick")
	}
	h.mustEval(tick("EVAL:A", 1, 0), tick("EVAL:A", 2.5, time.Second))
	if p, at, ok := h.eng.LastPrice("EVAL:A"); !ok || p != 2.5 || !at.Equal(t0.Add(time.Second)) {
		t.Fatalf("LastPrice = %v at %v (%v), want 2.5 at %v", p, at, ok, t0.Add(time.Second))
	}
	h.restart()
	if p, at, ok := h.eng.LastPrice("EVAL:A"); !ok || p != 2.5 || !at.Equal(t0.Add(time.Second)) {
		t.Fatalf("after restart LastPrice = %v at %v (%v), want the saved 2.5", p, at, ok)
	}
}

func TestLiveSymbolsSubscribeAndFire(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", `{"name":"btc","symbols":["BTC/USD","EVAL:A"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":0}}}`)
	h.eng.Live(Tick{Symbol: "BTC/USD", Price: 90000, Time: time.Now().UTC()})
	deadline := time.Now().Add(2 * time.Second)
	for len(h.alertsOf("u1")) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if n := len(h.alertsOf("u1")); n != 1 {
		t.Fatalf("alerts = %d, want 1 from a live tick", n)
	}
	h.restart()
	if subs := h.feed.subscribed(); !slices.Contains(subs, "BTC/USD") || slices.Contains(subs, "EVAL:A") {
		t.Fatalf("subscribed at boot = %v, want BTC/USD and never EVAL:", subs)
	}
}

const priceAbove1 = `"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}`

// When its last rule is deleted, a live symbol is dropped from the feed, so
// the next stream connection does not subscribe it (each costs a stream
// credit). A symbol another rule still uses stays; EVAL: symbols are never on
// the feed.
func TestDeletingTheLastRuleOnASymbolDropsItFromTheFeed(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	three := h.rule("u1", `{"name":"a","symbols":["BTC/USD","ETH/USD","EVAL:A"],`+priceAbove1+`}`)
	btc := h.rule("u2", `{"name":"b","symbols":["BTC/USD"],`+priceAbove1+`}`)
	if err := h.rules.Delete(ctx, "u1", three.ID); err != nil {
		t.Fatal(err)
	}
	h.sync()
	if got := h.feed.unsubscribed(); !slices.Equal(got, []string{"ETH/USD"}) {
		t.Fatalf("dropped = %q, want [ETH/USD]: BTC/USD still has a rule", got)
	}
	if err := h.rules.Delete(ctx, "u2", btc.ID); err != nil {
		t.Fatal(err)
	}
	h.sync()
	if got := h.feed.unsubscribed(); !slices.Equal(got, []string{"ETH/USD", "BTC/USD"}) {
		t.Fatalf("dropped = %q, want [ETH/USD BTC/USD]", got)
	}
}

// A dropped symbol may have missed prices, so a new rule on it fetches its
// candles from the API again instead of reading a history with a hole.
func TestRuleOnADroppedSymbolWarmsUpAgain(t *testing.T) {
	h := newHarness(t)
	calls := func() int {
		h.hist.mu.Lock()
		defer h.hist.mu.Unlock()
		return h.hist.calls
	}
	waitCalls := func(n int) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for calls() < n {
			if time.Now().After(deadline) {
				t.Fatalf("warm-ups = %d, want %d", calls(), n)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	body := `{"name":"s","symbols":["BTC/USD"],"condition":
		{"left":{"indicator":{"name":"sma","interval":"1min","time_period":2}},"op":"gt","right":{"value":1}}}`
	r := h.rule("u1", body)
	waitCalls(1)
	if err := h.rules.Delete(context.Background(), "u1", r.ID); err != nil {
		t.Fatal(err)
	}
	h.sync()
	h.rule("u1", body)
	waitCalls(2)
}
