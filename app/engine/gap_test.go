package engine

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bardrop/alert-engine/app/market"
	"github.com/bardrop/alert-engine/internal/db"
)

// minuteCandles is the API's 1min candles from first to last (times of the
// test day), closing at 1 for first and one more for each minute after. The
// minutes in skip have no candle: nothing traded in them.
func minuteCandles(first, last string, skip ...string) []market.Candle {
	var out []market.Candle
	for m := at(first); !m.After(at(last)); m = m.Add(time.Minute) {
		if slices.Contains(skip, m.Format(time.TimeOnly)) {
			continue
		}
		out = append(out, market.Candle{Start: m, Close: 1 + m.Sub(at(first)).Minutes()})
	}
	return out
}

func (f *fakeHistory) setCandles(key string, cs []market.Candle) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.candles == nil {
		f.candles = map[string][]market.Candle{}
	}
	f.candles[key] = cs
}

func (f *fakeHistory) callTimes() []time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.times)
}

func quickRefills(e *Engine) { e.refillWait = time.Millisecond }

const sma3 = "sma(1min,time_period=3)"

// near reports whether an alert value is want, up to float rounding.
func near(v any, want float64) bool {
	f, ok := v.(float64)
	return ok && math.Abs(f-want) < 1e-9
}

// The REST API can be minutes behind the stream. A warm-up fetched then ends
// before the first live candle, with minutes missing between: the indicator
// gives no value until a refill brings them.
func TestWarmUpHoleWaitsForTheRefill(t *testing.T) {
	h := newHarness(t, quickRefills)
	h.clock.set(at("15:03:01"))
	h.hist.setCandles("XYZ 1min", minuteCandles("14:50:00", "15:00:00")) // 2 minutes behind
	h.rule("u1", smaRule("XYZ", "1min", 3))
	h.waitCalls(1)
	release := h.hist.hold("XYZ 1min 3") // the refill waits until the API caught up
	defer release()
	h.live("XYZ", 50, "15:03:00", "15:03:02") // the first live candle: 15:01 and 15:02 are missing
	h.live("XYZ", 51, "15:04:00", "15:04:01") // closes 15:03 at 50
	h.sync()
	if as := h.alertsOf("u1"); len(as) != 0 {
		t.Fatalf("alerts %+v, want none while 15:01 and 15:02 are missing", as)
	}
	h.hist.setCandles("XYZ 1min", minuteCandles("14:50:00", "15:02:00"))
	release()
	h.waitCalls(2)
	h.live("XYZ", 51, "15:04:00", "15:04:30")
	h.sync()
	as := h.alertsOf("u1")
	if want := (12.0 + 13 + 50) / 3; len(as) != 1 || !near(as[0].Values[sma3], want) {
		t.Fatalf("alerts %+v, want one with sma %v: 15:01 and 15:02 from the refill, 15:03 live", as, want)
	}
}

// Refills go every 30 s for up to 7.5 min: a value comes at most 30 s after
// the API caught up, and a hole it never fills is read across after that.
func TestRefillsGoEvery30sForUpTo7AndAHalfMinutes(t *testing.T) {
	h := newHarness(t)
	if w := h.eng.refillWait; w != 30*time.Second || time.Duration(maxRefills)*w != 450*time.Second {
		t.Fatalf("refills every %v, %d times; want every 30s for 7.5 min", w, maxRefills)
	}
}

// A hole the API never fills is asked for again every refillWait, maxRefills
// times. Then the indicator reads across it, and its rules say so.
func TestHoleThatStaysIsAcceptedAfterMaxRefills(t *testing.T) {
	const wait = 40 * time.Millisecond
	h := newHarness(t, func(e *Engine) { e.refillWait = wait })
	h.clock.set(at("15:03:01"))
	h.hist.setCandles("XYZ 1min", minuteCandles("14:50:00", "15:00:00"))
	r := h.rule("u1", smaRule("XYZ", "1min", 3))
	h.waitCalls(1)
	h.live("XYZ", 50, "15:03:00", "15:03:02")
	h.waitCalls(1 + maxRefills)
	time.Sleep(5 * wait) // another refill would come within this
	h.sync()
	times := h.hist.callTimes()
	if len(times) != 1+maxRefills {
		t.Fatalf("%d calls, want %d: the warm-up and %d refills", len(times), 1+maxRefills, maxRefills)
	}
	for k := 1; k < len(times); k++ {
		if gap := times[k].Sub(times[k-1]); gap < wait {
			t.Fatalf("refill %d came %v after the call before, want at least %v", k, gap, wait)
		}
	}
	if took, most := times[len(times)-1].Sub(times[1]), time.Duration(maxRefills-1)*wait*3/2; took > most {
		t.Fatalf("the %d refills after the first took %v, want under %v: one every %v", maxRefills-1, took, most, wait)
	}
	h.live("XYZ", 50, "15:03:00", "15:03:40")
	h.sync()
	if as := h.alertsOf("u1"); len(as) != 1 {
		t.Fatalf("%d alerts, want 1: once the refills ran out, the indicator reads", len(as))
	}
	ps := h.eng.Problems(r)
	if len(ps) != 1 || !strings.Contains(ps[0].Reason, "hole") || !strings.Contains(ps[0].Reason, "15:01") {
		t.Fatalf("problems %+v, want one on the hole from 15:01", ps)
	}
}

// Twelve Data makes no candle for a minute with no trades. Once the API has
// the first live minute, a minute it still lacks before that was quiet, not
// late: the series is whole and the indicator reads it.
func TestQuietMinuteIsNoHoleOnceTheAPIHasTheLiveMinute(t *testing.T) {
	h := newHarness(t, quickRefills)
	h.clock.set(at("11:28:01"))
	h.hist.setCandles("XYZ 1min", minuteCandles("11:20:00", "11:26:00"))
	h.rule("u1", smaRule("XYZ", "1min", 3))
	h.waitCalls(1)
	release := h.hist.hold("XYZ 1min 3")
	defer release()
	h.live("XYZ", 50, "11:28:00", "11:28:05") // 11:27 is missing: late or quiet?
	h.live("XYZ", 51, "11:29:00", "11:29:01") // closes 11:28
	h.sync()
	if as := h.alertsOf("u1"); len(as) != 0 {
		t.Fatalf("alerts %+v, want none before the API shows 11:27", as)
	}
	h.hist.setCandles("XYZ 1min", minuteCandles("11:20:00", "11:28:00", "11:27:00"))
	release()
	h.waitCalls(2)
	h.live("XYZ", 51, "11:29:00", "11:29:30")
	h.sync()
	as := h.alertsOf("u1")
	if want := (6.0 + 7 + 9) / 3; len(as) != 1 || !near(as[0].Values[sma3], want) {
		t.Fatalf("alerts %+v, want one with sma %v over 11:25, 11:26 and 11:28", as, want)
	}
	time.Sleep(50 * time.Millisecond)
	if n := h.hist.callCount(); n != 2 {
		t.Fatalf("%d calls, want 2: no refill after the API showed 11:27 had no trades", n)
	}
}

// A gap whose first minute closed more than maxAPILag before the fetch is not
// a late API but a quiet symbol or a closed market: no refill, and the
// indicator reads at once.
func TestOldGapIsNoHole(t *testing.T) {
	h := newHarness(t, quickRefills)
	h.clock.set(at("11:28:01"))
	h.hist.setCandles("XYZ 1min", minuteCandles("11:00:00", "11:16:00")) // 11:17 closed at 11:18:00, 10m01s before
	h.rule("u1", smaRule("XYZ", "1min", 3))
	h.waitCalls(1)
	h.live("XYZ", 50, "11:28:00", "11:28:05")
	time.Sleep(50 * time.Millisecond) // a refill would come within this
	h.sync()
	if n := h.hist.callCount(); n != 1 {
		t.Fatalf("%d calls, want 1: no refill for an old gap", n)
	}
	if as := h.alertsOf("u1"); len(as) != 1 || !as[0].TriggeredAt.Equal(at("11:28:05")) {
		t.Fatalf("alerts %+v, want one at 11:28:05", as)
	}
}

// A series that was ready before a restart stays ready, even if the downtime
// left a hole: a value that went and came back would fire a level rule
// twice. The hole is still refilled.
func TestRestartHoleKeepsTheValueAndIsRefilled(t *testing.T) {
	h := newHarness(t, quickRefills)
	h.clock.set(at("15:00:30"))
	h.hist.setCandles("XYZ 1min", minuteCandles("14:50:00", "14:59:00"))
	h.rule("u1", smaRule("XYZ", "1min", 3))
	h.waitCalls(1)
	h.live("XYZ", 50, "15:00:00", "15:00:31")
	h.live("XYZ", 51, "15:01:00", "15:01:01") // closes 15:00
	h.sync()
	if n := len(h.alertsOf("u1")); n != 1 {
		t.Fatalf("%d alerts before the restart, want 1", n)
	}
	h.clock.set(at("15:04:30")) // down from 15:01 to 15:04
	h.hist.setCandles("XYZ 1min", minuteCandles("14:50:00", "15:01:00"))
	h.restart()
	h.waitCalls(2) // the boot warm-up landed: 15:02 and 15:03 are missing
	release := h.hist.hold("XYZ 1min 3")
	defer release()
	h.live("XYZ", 52, "15:04:00", "15:04:31")
	h.waitHist("no refill was asked", func(waiting, _ int) bool { return waiting == 1 })
	h.hist.setCandles("XYZ 1min", minuteCandles("14:50:00", "15:03:00"))
	release()
	h.waitCalls(3)
	h.live("XYZ", 52, "15:04:00", "15:04:40")
	h.sync()
	if n := len(h.alertsOf("u1")); n != 1 {
		t.Fatalf("%d alerts, want 1: the rule fired again after the restart", n)
	}
}

// A refill whose series goes before it pays stops, as a warm-up does.
func TestRefillOfADroppedSeriesStopsUnpaid(t *testing.T) {
	h := newHarness(t, quickRefills)
	h.clock.set(at("15:03:01"))
	h.hist.setCandles("XYZ 1min", minuteCandles("14:50:00", "15:00:00"))
	r := h.rule("u1", smaRule("XYZ", "1min", 3))
	h.waitCalls(1)
	release := h.hist.hold("XYZ 1min 3")
	defer release()
	h.live("XYZ", 50, "15:03:00", "15:03:02")
	h.waitHist("no refill was asked", func(waiting, _ int) bool { return waiting == 1 })
	if err := h.rules.Delete(context.Background(), "u1", r.ID); err != nil {
		t.Fatal(err)
	}
	h.waitHist("the refill did not stop", func(_, stopped int) bool { return stopped == 1 })
	if n := h.hist.callCount(); n != 1 {
		t.Fatalf("%d calls, want 1: the refill must not pay", n)
	}
}

// A refill that fails counts as one of the tries: the gap check asks again on
// its own schedule, and gives up after maxRefills, instead of waiting on a
// refill that will never land.
func TestFailedRefillCountsAsATry(t *testing.T) {
	h := newHarness(t, quickRefills)
	h.clock.set(at("15:03:01"))
	h.hist.setCandles("XYZ 1min", minuteCandles("14:50:00", "15:00:00"))
	h.rule("u1", smaRule("XYZ", "1min", 3))
	h.waitCalls(1)
	h.hist.mu.Lock()
	h.hist.err = errors.New("timeout")
	h.hist.mu.Unlock()
	h.live("XYZ", 50, "15:03:00", "15:03:02")
	h.waitCalls(1 + maxRefills)
	time.Sleep(50 * time.Millisecond)
	h.live("XYZ", 50, "15:03:00", "15:03:40")
	h.sync()
	if n := h.hist.callCount(); n != 1+maxRefills {
		t.Fatalf("%d calls, want %d: each failed refill is one try", n, 1+maxRefills)
	}
	if as := h.alertsOf("u1"); len(as) != 1 {
		t.Fatalf("%d alerts, want 1: the gap is read across once the tries ran out", len(as))
	}
}

// While a refill is on its way, another warm-up landing asks no second one.
func TestLandingWhileARefillWaitsAsksNoOther(t *testing.T) {
	h := newHarness(t, quickRefills)
	h.clock.set(at("15:03:01"))
	h.hist.setCandles("XYZ 1min", minuteCandles("14:50:00", "15:00:00"))
	h.rule("u1", smaRule("XYZ", "1min", 3))
	h.waitCalls(1)
	release := h.hist.hold("XYZ 1min 3")
	defer release()
	h.live("XYZ", 50, "15:03:00", "15:03:02")
	h.waitHist("no refill was asked", func(waiting, _ int) bool { return waiting == 1 })
	h.rule("u1", smaRule("XYZ", "1min", 5)) // its warm-up lands, with the gap still there
	h.waitCalls(2)
	time.Sleep(50 * time.Millisecond)
	if got := h.hist.askedFor(); !slices.Equal(got, []string{"XYZ 1min 3", "XYZ 1min 5"}) {
		t.Fatalf("asked %v, want the two warm-ups only: a refill is already waiting", got)
	}
}

// A late price for one minute of an open hole fills only that minute: the
// rest of the hole is still missing, so the indicator still waits.
func TestLateTickInsideAHoleKeepsItOpen(t *testing.T) {
	h := newHarness(t, quickRefills)
	h.clock.set(at("15:03:01"))
	h.hist.setCandles("XYZ 1min", minuteCandles("14:50:00", "15:00:00")) // 2 minutes behind
	h.rule("u1", smaRule("XYZ", "1min", 3))
	h.waitCalls(1)
	release := h.hist.hold("XYZ 1min 3") // the refill waits
	defer release()
	h.live("XYZ", 50, "15:03:00", "15:03:02") // the first live candle: 15:01 and 15:02 are missing
	h.live("XYZ", 51, "15:04:00", "15:04:01") // closes 15:03 at 50
	h.live("XYZ", 40, "15:02:00", "15:04:02") // late: a 15:02 price; 15:01 is still missing
	h.live("XYZ", 52, "15:04:00", "15:04:03")
	h.sync()
	if as := h.alertsOf("u1"); len(as) != 0 {
		t.Fatalf("alerts %+v, want none while 15:01 is missing", as)
	}
	h.hist.setCandles("XYZ 1min", minuteCandles("14:50:00", "15:02:00"))
	release()
	h.waitCalls(2)
	h.live("XYZ", 52, "15:04:00", "15:04:30")
	h.sync()
	as := h.alertsOf("u1")
	if want := (12.0 + 13 + 50) / 3; len(as) != 1 || !near(as[0].Values[sma3], want) {
		t.Fatalf("alerts %+v, want one with sma %v: 15:01 and 15:02 from the refill, 15:03 live", as, want)
	}
}

// killWithHoleOpen runs sma(3) on XYZ into a hole the API has not filled yet
// (15:01 and 15:02 missing, 15:03 live at 50) and stops the engine while
// its refill waits, as a kill would: the refill never lands.
func killWithHoleOpen(t *testing.T) *harness {
	t.Helper()
	h := newHarness(t, quickRefills)
	h.clock.set(at("15:03:01"))
	h.hist.setCandles("XYZ 1min", minuteCandles("14:50:00", "15:00:00")) // 2 minutes behind
	h.rule("u1", smaRule("XYZ", "1min", 3))
	h.waitCalls(1)
	release := h.hist.hold("XYZ 1min 3")
	defer release()                           // after the kill: the refill stopped unpaid
	h.live("XYZ", 50, "15:03:00", "15:03:02") // the first live candle: 15:01 and 15:02 are missing
	h.live("XYZ", 51, "15:04:00", "15:04:01") // closes 15:03 at 50
	h.waitHist("no refill was asked", func(waiting, _ int) bool { return waiting == 1 })
	h.sync()
	if as := h.alertsOf("u1"); len(as) != 0 {
		t.Fatalf("alerts %+v before the kill, want none while the hole is open", as)
	}
	h.shutdown()
	return h
}

// A hole still open when the engine dies is a hole after the restart too:
// the indicator was not ready, and it stays so until a refill fills the
// hole. The live 15:03 saved before the kill must not hide the missing 15:02.
func TestHoleOpenAtAKillIsRefilledAfterTheRestart(t *testing.T) {
	h := killWithHoleOpen(t)
	h.clock.set(at("15:04:05"))
	h.hist.setCandles("XYZ 1min", minuteCandles("14:50:00", "15:01:00")) // 15:02 still missing
	h.boot()
	h.waitCalls(2) // the boot warm-up
	release := h.hist.hold("XYZ 1min 3")
	defer release()
	h.hist.mu.Lock()
	before := h.hist.waiting
	h.hist.mu.Unlock()
	h.live("XYZ", 52, "15:04:00", "15:04:07")
	h.waitHist("no refill was asked after the restart", func(waiting, _ int) bool { return waiting == before+1 })
	h.sync()
	if as := h.alertsOf("u1"); len(as) != 0 {
		t.Fatalf("alerts %+v, want none while 15:02 is missing", as)
	}
	h.hist.setCandles("XYZ 1min", minuteCandles("14:50:00", "15:02:00"))
	release()
	h.waitCalls(3)
	h.live("XYZ", 52, "15:04:00", "15:04:30")
	h.sync()
	as := h.alertsOf("u1")
	if want := (12.0 + 13 + 50) / 3; len(as) != 1 || !near(as[0].Values[sma3], want) {
		t.Fatalf("alerts %+v, want one with sma %v: 15:01 and 15:02 from the refill, 15:03 saved live", as, want)
	}
}

// After a restart, a series loaded from the database makes no indicator
// ready that was not ready before until its boot warm-up lands: the saved
// candles may lack minutes, and only the API shows which.
func TestRestoredSeriesWaitsForItsBootWarmUp(t *testing.T) {
	h := killWithHoleOpen(t)
	h.clock.set(at("15:04:05"))
	h.hist.setCandles("XYZ 1min", minuteCandles("14:50:00", "15:03:00")) // the API caught up
	release := h.hist.hold("XYZ 1min 3")                                 // the boot warm-up waits
	defer release()
	h.boot()
	h.live("XYZ", 52, "15:04:00", "15:04:07")
	h.sync()
	if as := h.alertsOf("u1"); len(as) != 0 {
		t.Fatalf("alerts %+v, want none before the boot warm-up: the saved candles lack 15:01 and 15:02", as)
	}
	release()
	h.waitCalls(2)
	h.live("XYZ", 52, "15:04:00", "15:04:30")
	h.sync()
	as := h.alertsOf("u1")
	if want := (12.0 + 13 + 14) / 3; len(as) != 1 || !near(as[0].Values[sma3], want) {
		t.Fatalf("alerts %+v, want one with sma %v: the API's 15:01 to 15:03", as, want)
	}
}

// dropReadyList rewrites the saved state of symbol as it was before ready
// lists were saved: no "ready" key.
func dropReadyList(t *testing.T, path, symbol string) {
	t.Helper()
	conn, err := db.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	var raw string
	if err := conn.QueryRow(`SELECT state FROM symbol_state WHERE symbol = ?`, symbol).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var st map[string]any
	if err := json.Unmarshal([]byte(raw), &st); err != nil {
		t.Fatal(err)
	}
	if _, ok := st["ready"]; !ok {
		t.Fatalf("state %s has no ready list", raw)
	}
	delete(st, "ready")
	out, err := json.Marshal(st)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(`UPDATE symbol_state SET state = ? WHERE symbol = ?`, string(out), symbol); err != nil {
		t.Fatal(err)
	}
}

// State saved before ready lists existed marks indicators ready by their
// candles at the first boot, as then: a value that was there stays, so a
// rule that holds does not fire again.
func TestStateWithoutAReadyListKeepsValuesByCount(t *testing.T) {
	h := newHarness(t)
	h.clock.set(at("15:00:30"))
	h.hist.setCandles("XYZ 1min", minuteCandles("14:50:00", "14:59:00"))
	h.rule("u1", smaRule("XYZ", "1min", 3))
	h.waitCalls(1)
	h.live("XYZ", 50, "15:00:00", "15:00:31")
	h.sync()
	if n := len(h.alertsOf("u1")); n != 1 {
		t.Fatalf("%d alerts before the restart, want 1", n)
	}
	h.shutdown()
	dropReadyList(t, h.path, "XYZ")
	release := h.hist.hold("XYZ 1min 3") // the boot warm-up waits
	defer release()
	h.boot()
	h.live("XYZ", 50, "15:01:00", "15:01:05")
	h.sync()
	release()
	h.waitCalls(2)
	h.live("XYZ", 50, "15:01:00", "15:01:30")
	h.sync()
	if n := len(h.alertsOf("u1")); n != 1 {
		t.Fatalf("%d alerts, want 1: the value stayed across the restart", n)
	}
}

// A refill asks for what the series keeps when it goes out, not when it was
// planned: a rule that needs more came meanwhile, and a smaller refill would
// be thrown away, a credit and a try lost.
func TestRefillAsksForWhatTheSeriesKeepsWhenItGoes(t *testing.T) {
	h := newHarness(t, func(e *Engine) { e.refillWait = 200 * time.Millisecond })
	h.clock.set(at("15:03:01"))
	h.hist.setCandles("XYZ 1min", minuteCandles("14:50:00", "15:00:00"))
	h.rule("u1", smaRule("XYZ", "1min", 3))
	h.waitCalls(1)
	h.live("XYZ", 50, "15:03:00", "15:03:02") // a hole: the refill waits 200 ms
	h.sync()
	h.rule("u1", smaRule("XYZ", "1min", 5)) // its warm-up lands first; the hole is still there
	h.waitCalls(3)
	if got := h.hist.askedFor(); len(got) < 3 || !slices.Equal(got[:3], []string{"XYZ 1min 3", "XYZ 1min 5", "XYZ 1min 5"}) {
		t.Fatalf("asked %v, want the refill for 5: the series keeps 5 when it goes", got)
	}
}

// A refill whose hole closed while it waited, here by the warm-up of a rule
// that needs more, is not sent: it would only spend a credit.
func TestRefillIsDroppedWhenTheHoleClosedMeanwhile(t *testing.T) {
	const wait = 100 * time.Millisecond
	h := newHarness(t, func(e *Engine) { e.refillWait = wait })
	h.clock.set(at("15:03:01"))
	h.hist.setCandles("XYZ 1min", minuteCandles("14:50:00", "15:00:00"))
	h.rule("u1", smaRule("XYZ", "1min", 3))
	h.waitCalls(1)
	h.live("XYZ", 50, "15:03:00", "15:03:02") // a hole: the refill waits
	h.sync()
	h.hist.setCandles("XYZ 1min", minuteCandles("14:50:00", "15:02:00")) // the API caught up
	h.rule("u1", smaRule("XYZ", "1min", 5))                              // its warm-up closes the hole
	h.waitCalls(2)
	time.Sleep(3 * wait)
	if got := h.hist.askedFor(); !slices.Equal(got, []string{"XYZ 1min 3", "XYZ 1min 5"}) {
		t.Fatalf("asked %v, want no refill: the warm-up for 5 closed the hole", got)
	}
}

// A hole that has left the indicator's window holds nothing back: the
// series keeps only what its indicators read, and none of that is missing.
func TestHoleThatLeftTheWindowHoldsNothingBack(t *testing.T) {
	h := newHarness(t, quickRefills)
	h.clock.set(at("15:03:01"))
	h.hist.setCandles("XYZ 1min", minuteCandles("14:50:00", "15:00:00")) // 2 minutes behind
	h.rule("u1", smaRule("XYZ", "1min", 3))
	h.waitCalls(1)
	release := h.hist.hold("XYZ 1min 3") // the refill never lands
	defer release()
	h.live("XYZ", 50, "15:03:00", "15:03:02") // 15:01 and 15:02 are missing
	h.live("XYZ", 51, "15:04:00", "15:04:01")
	h.live("XYZ", 52, "15:05:00", "15:05:01")
	h.sync()
	if as := h.alertsOf("u1"); len(as) != 0 {
		t.Fatalf("alerts %+v, want none while the hole is in the window", as)
	}
	h.live("XYZ", 53, "15:06:00", "15:06:01") // closes 15:05: the window is 15:03 to 15:05
	h.sync()
	as := h.alertsOf("u1")
	if want := (50.0 + 51 + 52) / 3; len(as) != 1 || !near(as[0].Values[sma3], want) {
		t.Fatalf("alerts %+v, want one with sma %v over the live 15:03 to 15:05", as, want)
	}
}

// A series loaded from the database whose boot warm-up gives up counts its
// saved candles as they are: the API will not show what they lack, and
// waiting for it would leave the indicator without a value for good.
func TestRestoredSeriesCountsAsItIsWhenItsWarmUpGivesUp(t *testing.T) {
	h := killWithHoleOpen(t)
	h.hist.mu.Lock()
	h.hist.err = &market.APIError{Code: 400, Message: "symbol not found"} // refused: no retry
	h.hist.mu.Unlock()
	h.boot()
	h.waitCalls(2)
	h.live("XYZ", 52, "15:04:00", "15:04:07")
	h.sync()
	if as := h.alertsOf("u1"); len(as) != 1 {
		t.Fatalf("alerts %+v, want one: with no warm-up coming, the saved candles count", as)
	}
}

// A refill does not go while another warm-up of its series is on its way,
// such as one a new rule asked for that waits for a credit: that one brings
// the API's newest candles, and its landing checks the hole again and plans
// the next refill.
func TestRefillWaitsForAWarmUpOnItsWay(t *testing.T) {
	const wait = 100 * time.Millisecond
	h := newHarness(t, func(e *Engine) { e.refillWait = wait })
	h.clock.set(at("15:03:01"))
	h.hist.setCandles("XYZ 1min", minuteCandles("14:50:00", "15:00:00")) // 2 minutes behind
	h.rule("u1", smaRule("XYZ", "1min", 3))
	h.waitCalls(1)
	h.live("XYZ", 50, "15:03:00", "15:03:02") // a hole: the refill waits
	h.sync()
	release := h.hist.hold("XYZ 1min 5") // the warm-up for 5 waits, as for a credit
	defer release()
	h.rule("u1", smaRule("XYZ", "1min", 5))
	h.waitHist("the warm-up for 5 did not start", func(waiting, _ int) bool { return waiting == 1 })
	time.Sleep(2 * wait) // the refill's time comes while it waits
	release()            // it lands; the hole is still open
	h.waitCalls(3)
	times, asked := h.hist.callTimes(), h.hist.askedFor()
	if !slices.Equal(asked[:3], []string{"XYZ 1min 3", "XYZ 1min 5", "XYZ 1min 5"}) {
		t.Fatalf("asked %v, want the warm-ups for 3 and 5, then one refill for 5", asked)
	}
	if gap := times[2].Sub(times[1]); gap < wait {
		t.Fatalf("the refill came %v after the warm-up for 5, want at least %v: it went while that one was on its way", gap, wait)
	}
}

func TestRefillLandingKeepsCountingAWarmUpOnItsWay(t *testing.T) {
	const wait = 100 * time.Millisecond
	h := newHarness(t, func(e *Engine) { e.refillWait = wait })
	h.clock.set(at("15:03:01"))
	h.hist.setCandles("XYZ 1min", minuteCandles("14:50:00", "15:00:00")) // 2 minutes behind
	h.rule("u1", smaRule("XYZ", "1min", 3))
	h.waitCalls(1)
	releaseRefill := h.hist.hold("XYZ 1min 3") // the refill waits, as for a credit
	defer releaseRefill()
	h.live("XYZ", 50, "15:03:00", "15:03:02") // a hole: a refill goes
	h.waitHist("the refill did not start", func(waiting, _ int) bool { return waiting == 1 })
	release := h.hist.hold("XYZ 1min 5") // and so does the warm-up for 5
	defer release()
	h.rule("u1", smaRule("XYZ", "1min", 5))
	h.waitHist("the warm-up for 5 did not start", func(waiting, _ int) bool { return waiting == 2 })
	releaseRefill()      // the refill lands; the hole is still open
	time.Sleep(2 * wait) // the next refill's time comes while the warm-up for 5 waits
	release()
	h.waitCalls(4)
	times, asked := h.hist.callTimes(), h.hist.askedFor()
	if !slices.Equal(asked[:4], []string{"XYZ 1min 3", "XYZ 1min 3", "XYZ 1min 5", "XYZ 1min 5"}) {
		t.Fatalf("asked %v, want the warm-up for 3, its refill, the warm-up for 5, then one refill for 5", asked)
	}
	if gap := times[3].Sub(times[2]); gap < wait {
		t.Fatalf("the next refill came %v after the warm-up for 5, want at least %v: it went while that one was on its way", gap, wait)
	}
}

func TestRefillGoesAFullWaitAfterTheLastLanding(t *testing.T) {
	const wait = 400 * time.Millisecond
	h := newHarness(t, func(e *Engine) { e.refillWait = wait })
	h.clock.set(at("15:03:01"))
	h.hist.setCandles("XYZ 1min", minuteCandles("14:50:00", "15:00:00")) // 2 minutes behind
	h.rule("u1", smaRule("XYZ", "1min", 3))
	h.waitCalls(1)
	h.live("XYZ", 50, "15:03:00", "15:03:02") // a hole: the refill waits
	h.sync()
	time.Sleep(wait / 2)
	h.rule("u1", smaRule("XYZ", "1min", 5)) // its warm-up lands halfway; the hole is still there
	h.waitCalls(3)
	times, asked := h.hist.callTimes(), h.hist.askedFor()
	if !slices.Equal(asked[:3], []string{"XYZ 1min 3", "XYZ 1min 5", "XYZ 1min 5"}) {
		t.Fatalf("asked %v, want the warm-ups for 3 and 5, then one refill for 5", asked)
	}
	switch gap := times[2].Sub(times[1]); {
	case gap < wait:
		t.Fatalf("the refill came %v after the warm-up for 5 landed, want at least %v: the API had just been asked", gap, wait)
	case gap >= wait*5/4:
		t.Fatalf("the refill came %v after the warm-up for 5 landed, want about %v: it waited longer than needed", gap, wait)
	}
}
