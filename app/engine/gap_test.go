package engine

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bardrop/alert-engine/app/market"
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

// A hole the API never fills is asked for again 4 times, each wait twice the
// last. Then the indicator reads across it, and its rules say so.
func TestHoleThatStaysIsAcceptedAfterFourRefills(t *testing.T) {
	const wait = 20 * time.Millisecond
	h := newHarness(t, func(e *Engine) { e.refillWait = wait })
	h.clock.set(at("15:03:01"))
	h.hist.setCandles("XYZ 1min", minuteCandles("14:50:00", "15:00:00"))
	r := h.rule("u1", smaRule("XYZ", "1min", 3))
	h.waitCalls(1)
	h.live("XYZ", 50, "15:03:00", "15:03:02")
	h.waitCalls(1 + maxRefills)
	time.Sleep(16 * wait) // a fifth refill would wait 16 * wait
	h.sync()
	times := h.hist.callTimes()
	if len(times) != 1+maxRefills {
		t.Fatalf("%d calls, want %d: the warm-up and %d refills", len(times), 1+maxRefills, maxRefills)
	}
	for k := 1; k < len(times); k++ {
		if gap, want := times[k].Sub(times[k-1]), wait<<(k-1); gap < want {
			t.Fatalf("refill %d came %v after the call before, want at least %v", k, gap, want)
		}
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
