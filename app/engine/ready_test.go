package engine

import (
	"fmt"
	"testing"
	"time"

	"github.com/bardrop/alert-engine/app/market"
)

// emaRule holds whenever ema(period) on 1min has a value: every close is
// above 0.
func emaRule(symbol string, period int) string {
	return fmt.Sprintf(`{"name":"e","symbols":[%q],"condition":
		{"left":{"indicator":{"name":"ema","interval":"1min","time_period":%d}},"op":"gt","right":{"value":0}}}`,
		symbol, period)
}

// liveNow sends a live tick in the current minute and waits for its commit.
func (h *harness) liveNow(sym string, price float64) {
	h.eng.Live(Tick{Symbol: sym, Price: price, Time: time.Now().UTC()})
	h.sync()
}

// waitCalls returns once n warm-up fetches were made and their results had
// time to reach the loop.
func (h *harness) waitCalls(n int) {
	h.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for h.hist.callCount() < n {
		if time.Now().After(deadline) {
			h.t.Fatalf("%d warm-up calls, want %d", h.hist.callCount(), n)
		}
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond)
	h.sync()
}

// A live indicator gives no value until its series holds what it needs.
// ema(9) counts as ready after 9 closes, but needs 56 for its seed to weigh
// under 1e-4. Added to a series that holds the 20 candles of sma(20), it must
// not read those 20 while its own warm-up is on the way.
func TestLiveIndicatorWaitsForItsWarmUp(t *testing.T) {
	h := newHarness(t)
	h.hist.candles = map[string][]market.Candle{"BTC/USD 1min": liveHistory(100, time.Minute)}
	h.rule("u1", smaRule("BTC/USD", "1min", 20))
	h.waitSeries("BTC/USD", "1min", "want 20 candles", func(sr *series) bool { return sr != nil && len(sr.closed) == 20 })
	release := h.hist.hold("BTC/USD 1min 56")
	defer release()
	h.rule("u2", emaRule("BTC/USD", 9))
	h.liveNow("BTC/USD", 100)
	if as := h.alertsOf("u2"); len(as) != 0 {
		t.Fatalf("ema(9) fired on the 20 candles of sma(20), before its warm-up: %+v", as)
	}
	release()
	h.waitSeries("BTC/USD", "1min", "want 56 candles", func(sr *series) bool { return len(sr.closed) == 56 })
	h.liveNow("BTC/USD", 100)
	if as := h.alertsOf("u2"); len(as) != 1 {
		t.Fatalf("%d alerts after the warm-up, want 1", len(as))
	}
}

// With no warm-up (the API refused it), a live indicator waits for that many
// live candles: ema(9) is read from the 56th close on, not from the 9th.
func TestLiveIndicatorWithoutWarmUpWaitsForLiveCandles(t *testing.T) {
	h := newHarness(t)
	h.hist.mu.Lock()
	h.hist.err = &market.APIError{Code: 400, Message: "symbol not found"}
	h.hist.mu.Unlock()
	h.rule("u1", emaRule("XYZ", 9))
	for m := range 58 { // the tick of minute m closes candle m-1: m candles are closed after it
		h.live("XYZ", float64(10+m), fmt.Sprintf("15:%02d:00", m), fmt.Sprintf("15:%02d:01", m))
	}
	h.sync()
	as := h.alertsOf("u1")
	if len(as) != 1 || !as[0].TriggeredAt.Equal(at("15:56:01")) {
		t.Fatalf("alerts %+v, want one at 15:56:01, when the 56th candle closed", as)
	}
}

// An EVAL: indicator is read as soon as it is ready, as the graders'
// reference does: ema(9) fires on the tick that closes the 9th candle, not
// the 56th.
func TestEvalIndicatorIsReadAsSoonAsReady(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", emaRule("EVAL:A", 9))
	ticks := minuteTicks("EVAL:A", 0, 12, func(i int) float64 { return float64(10 + i) })
	h.mustEval(ticks...)
	as := h.alertsOf("u1")
	if len(as) != 1 || !as[0].TriggeredAt.Equal(ticks[9].Time) {
		t.Fatalf("alerts %+v, want one at %v, when the 9th candle closed", as, ticks[9].Time)
	}
}

// A warm-up that returns fewer candles than it asked for is all the history
// the API has: the indicator reads it.
func TestShortAPIHistoryIsEnough(t *testing.T) {
	h := newHarness(t)
	h.hist.candles = map[string][]market.Candle{"BTC/USD 1min": liveHistory(30, time.Minute)}
	h.rule("u1", emaRule("BTC/USD", 9))
	h.waitSeries("BTC/USD", "1min", "want the 30 candles there are", func(sr *series) bool { return sr != nil && len(sr.closed) == 30 })
	h.liveNow("BTC/USD", 100)
	if as := h.alertsOf("u1"); len(as) != 1 {
		t.Fatalf("%d alerts, want 1: the API's 30 candles are all there is", len(as))
	}
}

// After a restart such a series still reads its short history at once, so a
// true rule does not fire a second time when the boot warm-up lands.
func TestShortAPIHistoryStaysReadyAfterRestart(t *testing.T) {
	h := newHarness(t)
	h.hist.candles = map[string][]market.Candle{"BTC/USD 1min": liveHistory(30, time.Minute)}
	h.rule("u1", emaRule("BTC/USD", 9))
	h.waitSeries("BTC/USD", "1min", "want 30 candles", func(sr *series) bool { return sr != nil && len(sr.closed) == 30 })
	h.liveNow("BTC/USD", 100)
	release := h.hist.hold("BTC/USD 1min 56") // the boot warm-up
	defer release()
	h.restart()
	h.liveNow("BTC/USD", 100)
	release()
	h.waitCalls(2)
	h.liveNow("BTC/USD", 100)
	if as := h.alertsOf("u1"); len(as) != 1 {
		t.Fatalf("%d alerts, want 1: the rule fired again after the restart", len(as))
	}
}
