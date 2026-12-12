package news

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/bardrop/alert-engine/app/alert"
	"github.com/bardrop/alert-engine/app/market"
	"github.com/bardrop/alert-engine/app/rule"
	"github.com/bardrop/alert-engine/internal/db"
)

// fakeSource serves press releases like the API: newest first, from since
// on, in pages. It records every call.
type fakeSource struct {
	mu       sync.Mutex
	releases map[string][]market.Release // by symbol, newest first
	errs     map[string]error
	calls    []call
}

type call struct {
	symbol string
	since  time.Time
	page   int
}

func (f *fakeSource) PressReleases(_ context.Context, symbol string, since time.Time, page, n int) ([]market.Release, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, call{symbol, since, page})
	if err := f.errs[symbol]; err != nil {
		return nil, err
	}
	var matching []market.Release
	for _, r := range f.releases[symbol] {
		if !r.Time.Before(since) {
			matching = append(matching, r)
		}
	}
	start := (page - 1) * n
	if start >= len(matching) {
		return nil, nil
	}
	return matching[start:min(start+n, len(matching))], nil
}

// publish adds a release on top, as the newest.
func (f *fakeSource) publish(symbol, id string, at time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.releases == nil {
		f.releases = map[string][]market.Release{}
	}
	f.releases[symbol] = slices.Insert(f.releases[symbol], 0, market.Release{ID: id, Time: at, Title: "Title of " + id})
}

func (f *fakeSource) callsFor(symbol string) []call {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []call
	for _, c := range f.calls {
		if c.symbol == symbol {
			out = append(out, c)
		}
	}
	return out
}

type harness struct {
	t      *testing.T
	path   string
	src    *fakeSource
	now    time.Time
	conn   *sql.DB
	rules  *rule.Service
	worker *Worker
}

// newHarness boots a worker on a new database, as the server does.
func newHarness(t *testing.T) *harness {
	h := &harness{t: t, path: filepath.Join(t.TempDir(), "engine.db"), src: &fakeSource{}, now: time.Now()}
	h.boot()
	return h
}

// boot opens the database and loads the worker; called again, it is a restart.
func (h *harness) boot() {
	h.t.Helper()
	conn, err := db.Open(h.path)
	if err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(func() { _ = conn.Close() })
	h.conn = conn
	h.worker = NewWorker(h.src, conn, slog.New(slog.DiscardHandler))
	h.worker.now = func() time.Time { return h.now }
	h.rules = rule.NewService(rule.NewRepository(conn), h.worker)
	all, err := h.rules.All(context.Background())
	if err != nil {
		h.t.Fatal(err)
	}
	if err := h.worker.Load(context.Background(), all); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) create(symbols ...string) rule.Rule {
	h.t.Helper()
	list, _ := json.Marshal(symbols)
	r, err := h.rules.Create(context.Background(), "u1", fmt.Appendf(nil, `{"name":"news","symbols":%s,"condition":{"news":{}}}`, list))
	if err != nil {
		h.t.Fatal(err)
	}
	return r
}

func (h *harness) pass() {
	h.t.Helper()
	h.worker.pass(context.Background())
}

// alertIDs returns the IDs of u1's alerts, sorted.
func (h *harness) alertIDs() []string {
	h.t.Helper()
	as, err := alert.NewRepository(h.conn).Since(context.Background(), "u1", time.Time{}, 1000)
	if err != nil {
		h.t.Fatal(err)
	}
	ids := make([]string, len(as))
	for i, a := range as {
		ids[i] = a.ID
	}
	slices.Sort(ids)
	return ids
}

func (h *harness) wantAlerts(want ...string) {
	h.t.Helper()
	slices.Sort(want)
	if got := h.alertIDs(); !slices.Equal(got, want) {
		h.t.Fatalf("alerts = %v\nwant %v", got, want)
	}
}

func TestFiresOnceForEachReleaseAfterTheRuleWasMade(t *testing.T) {
	h := newHarness(t)
	r := h.create("MSFT")
	h.src.publish("MSFT", "OLD", r.CreatedAt.Add(-time.Hour))
	h.src.publish("MSFT", "DIV", r.CreatedAt.Add(30*time.Second))
	h.now = r.CreatedAt.Add(time.Minute)

	h.pass()
	h.wantAlerts(r.ID + ":MSFT:news:DIV")
	as, _ := alert.NewRepository(h.conn).Since(context.Background(), "u1", time.Time{}, 10)
	a := as[0]
	if !a.TriggeredAt.Equal(r.CreatedAt.Add(30*time.Second)) || a.Values["title"] != "Title of DIV" || a.Values["release_id"] != "DIV" {
		t.Errorf("alert = %+v, want triggered at the release time with its title and id", a)
	}

	h.now = h.now.Add(pollEvery)
	h.pass()
	h.boot() // a restart keeps what was seen
	h.pass()
	h.wantAlerts(r.ID + ":MSFT:news:DIV")

	h.src.publish("MSFT", "NEW", h.now)
	h.now = h.now.Add(pollEvery)
	h.pass()
	h.wantAlerts(r.ID+":MSFT:news:DIV", r.ID+":MSFT:news:NEW")
}

func TestAsksOncePerSymbolForAllItsRules(t *testing.T) {
	h := newHarness(t)
	first := h.create("MSFT")
	second := h.create("MSFT", "AAPL")
	h.src.publish("MSFT", "M1", second.CreatedAt.Add(time.Second))
	h.src.publish("AAPL", "A1", second.CreatedAt.Add(time.Second))
	h.now = second.CreatedAt.Add(time.Minute)

	h.pass()
	h.wantAlerts(first.ID+":MSFT:news:M1", second.ID+":MSFT:news:M1", second.ID+":AAPL:news:A1")
	msft := h.src.callsFor("MSFT")
	if len(msft) != 1 || len(h.src.callsFor("AAPL")) != 1 {
		t.Fatalf("calls = %v, want one per symbol", h.src.calls)
	}
	if !msft[0].since.Equal(first.CreatedAt) {
		t.Errorf("asked MSFT since %v, want since the oldest rule was made, %v", msft[0].since, first.CreatedAt)
	}
}

func TestLooksBackOneDayAtMost(t *testing.T) {
	h := newHarness(t)
	h.create("MSFT")
	h.now = h.now.Add(72 * time.Hour)

	h.pass()
	if c := h.src.callsFor("MSFT"); len(c) != 1 || !c[0].since.Equal(h.now.Add(-lookback)) {
		t.Errorf("calls = %v, want one since %v", c, h.now.Add(-lookback))
	}
}

func TestAsksAtMostOncePerInterval(t *testing.T) {
	h := newHarness(t)
	h.create("MSFT")

	h.pass()
	h.pass()
	if n := len(h.src.callsFor("MSFT")); n != 1 {
		t.Fatalf("%d calls, want 1 within %v", n, pollEvery)
	}
	h.now = h.now.Add(pollEvery)
	h.pass()
	if n := len(h.src.callsFor("MSFT")); n != 2 {
		t.Errorf("%d calls, want 2 after %v", n, pollEvery)
	}
}

func TestReadsPagesUntilAShortOne(t *testing.T) {
	h := newHarness(t)
	r := h.create("MSFT")
	var want []string
	for i := range 23 {
		id := fmt.Sprintf("R%02d", i)
		h.src.publish("MSFT", id, r.CreatedAt.Add(time.Duration(i+1)*time.Second))
		want = append(want, r.ID+":MSFT:news:"+id)
	}
	h.now = r.CreatedAt.Add(time.Minute)

	h.pass()
	h.wantAlerts(want...)
	var pages []int
	for _, c := range h.src.callsFor("MSFT") {
		pages = append(pages, c.page)
	}
	if !slices.Equal(pages, []int{1, 2, 3}) {
		t.Errorf("asked for pages %v, want 1, 2 and 3", pages)
	}
}

func TestStopsAtMaxPages(t *testing.T) {
	h := newHarness(t)
	r := h.create("MSFT")
	for i := range pageSize * (maxPages + 2) {
		h.src.publish("MSFT", fmt.Sprintf("R%03d", i), r.CreatedAt.Add(time.Duration(i+1)*time.Second))
	}
	h.now = r.CreatedAt.Add(time.Hour)

	h.pass()
	if n := len(h.src.callsFor("MSFT")); n != maxPages {
		t.Errorf("%d calls, want %d", n, maxPages)
	}
	if n := len(h.alertIDs()); n != pageSize*maxPages {
		t.Errorf("%d alerts, want the %d newest", n, pageSize*maxPages)
	}
}

func TestDeletedRuleIsNotAsked(t *testing.T) {
	h := newHarness(t)
	r := h.create("MSFT")
	if err := h.rules.Delete(context.Background(), "u1", r.ID); err != nil {
		t.Fatal(err)
	}

	h.pass()
	if c := h.src.callsFor("MSFT"); len(c) != 0 {
		t.Errorf("calls = %v, want none", c)
	}
}

func TestRejectedSymbolWaits(t *testing.T) {
	h := newHarness(t)
	h.create("NOPE", "DOWN")
	h.src.errs = map[string]error{
		"NOPE": &market.APIError{Code: 404, Message: "**symbol** not found"},
		"DOWN": &market.APIError{Code: 500, Message: "internal error"},
	}

	h.pass()
	h.now = h.now.Add(pollEvery)
	h.pass()
	if nope, down := len(h.src.callsFor("NOPE")), len(h.src.callsFor("DOWN")); nope != 1 || down != 2 {
		t.Fatalf("calls: NOPE %d, DOWN %d; want 1 and 2: only a symbol the API refuses waits", nope, down)
	}
	h.now = h.now.Add(rejectedWait)
	h.pass()
	if n := len(h.src.callsFor("NOPE")); n != 2 {
		t.Errorf("NOPE asked %d times, want 2 after %v", n, rejectedWait)
	}
}

func TestForgetsReleasesTheQueryCanNoLongerReturn(t *testing.T) {
	h := newHarness(t)
	r := h.create("MSFT")
	h.src.publish("MSFT", "DIV", r.CreatedAt.Add(time.Second))
	h.now = r.CreatedAt.Add(time.Minute)
	h.pass()

	h.now = h.now.Add(lookback + 2*time.Hour)
	h.pass()
	stored, err := rule.NewStateStore(h.conn).Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got := string(stored[rule.Pair{RuleID: r.ID, Symbol: "MSFT"}]); got != `{"seen":{}}` {
		t.Errorf("stored state = %s, want the old release forgotten", got)
	}
	h.wantAlerts(r.ID + ":MSFT:news:DIV")
}

// blockingSource holds each call until its context ends, as a call waiting
// for a credit does.
type blockingSource struct {
	waiting chan struct{} // gets a value when a call starts waiting
	release chan struct{} // closed when the test ends
}

func (b *blockingSource) PressReleases(ctx context.Context, _ string, _ time.Time, _, _ int) ([]market.Release, error) {
	b.waiting <- struct{}{}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-b.release:
		return nil, context.Canceled
	}
}

// A rule deleted after a pass took its jobs is not paid for.
func TestRuleDeletedDuringAPassIsNotAsked(t *testing.T) {
	h := newHarness(t)
	r := h.create("MSFT")
	jobs := h.worker.dueJobs(h.now)
	if err := h.rules.Delete(context.Background(), "u1", r.ID); err != nil {
		t.Fatal(err)
	}
	for _, j := range jobs {
		h.worker.poll(context.Background(), j)
	}
	if c := h.src.callsFor("MSFT"); len(c) != 0 {
		t.Errorf("calls = %v, want none: no rule reads MSFT any more", c)
	}
}

// A poll waiting for a credit stops when the last rule on its symbol goes,
// and leaves no problem behind.
func TestPollStopsWhenItsLastRuleGoes(t *testing.T) {
	h := newHarness(t)
	src := &blockingSource{waiting: make(chan struct{}, 1), release: make(chan struct{})}
	t.Cleanup(func() { close(src.release) })
	h.worker.src = src
	r := h.create("MSFT")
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
		t.Fatal("the poll of MSFT goes on after its last rule went")
	}
	if ps := h.worker.Problems(r); len(ps) != 0 {
		t.Fatalf("problems %+v, want none: MSFT was dropped, not broken", ps)
	}
}
