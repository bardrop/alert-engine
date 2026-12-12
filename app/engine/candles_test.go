package engine

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/bardrop/alert-engine/app/market"
)

// fakeHistory serves warm-up candles for live symbols.
type fakeHistory struct {
	mu      sync.Mutex
	candles map[string][]market.Candle // by symbol + " " + interval
	calls   int
}

func (f *fakeHistory) TimeSeries(_ context.Context, symbol, interval string, n int) ([]market.Candle, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	c, ok := f.candles[symbol+" "+interval]
	if !ok {
		return nil, errors.New("no data")
	}
	return c[max(0, len(c)-n):], nil
}

const sma2Cross10 = `{"name":"sma","symbols":["EVAL:A"],"condition":
	{"left":{"indicator":{"name":"sma","interval":"1min","time_period":2}},"op":"crosses_above","right":{"value":10}}}`

func at(hhmmss string) time.Time {
	t, err := time.Parse(time.TimeOnly, hhmmss)
	if err != nil {
		panic(err)
	}
	return time.Date(2026, 12, 12, t.Hour(), t.Minute(), t.Second(), 0, time.UTC)
}

func evalTick(sym string, price float64, hhmmss string) Tick {
	return Tick{Symbol: sym, Price: price, Time: at(hhmmss)}
}

// A candle closes on the first tick of the next minute, with the last price
// of its own minute; the rule sees the new indicator value on that tick.
func TestCandleClosesOnNextBucket(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", sma2Cross10)
	h.mustEval(
		evalTick("EVAL:A", 5, "15:00:10"),
		evalTick("EVAL:A", 5, "15:01:10"),  // closes 15:00 at 5
		evalTick("EVAL:A", 20, "15:02:10"), // closes 15:01 at 5: sma = 5
		evalTick("EVAL:A", 30, "15:02:50"), // same minute: nothing closes
	)
	if n := len(h.alertsOf("u1")); n != 0 {
		t.Fatalf("alerts before the 15:02 candle closes = %d, want 0", n)
	}
	h.mustEval(evalTick("EVAL:A", 30, "15:03:10")) // closes 15:02 at 30: sma = 17.5, crosses 10
	as := h.alertsOf("u1")
	if len(as) != 1 || !as[0].TriggeredAt.Equal(at("15:03:10")) || as[0].Values["sma(1min,time_period=2)"] != 17.5 {
		t.Fatalf("alerts = %+v, want one at 15:03:10 with sma 17.5", as)
	}
}

// An indicator created after ticks arrived is built from the candles so far.
func TestIndicatorSeesEarlierCandles(t *testing.T) {
	h := newHarness(t)
	h.mustEval(
		evalTick("EVAL:B", 5, "15:00:10"),
		evalTick("EVAL:B", 7, "15:01:10"),
		evalTick("EVAL:B", 9, "15:02:10"),
	)
	h.rule("u1", `{"name":"b","symbols":["EVAL:B"],"condition":
		{"left":{"indicator":{"name":"sma","interval":"1min","time_period":2}},"op":"gt","right":{"value":0}}}`)
	h.mustEval(evalTick("EVAL:B", 9, "15:02:20"))
	as := h.alertsOf("u1")
	if len(as) != 1 || as[0].Values["sma(1min,time_period=2)"] != 6.0 {
		t.Fatalf("alerts = %+v, want one with sma 6 from the candles before the rule", as)
	}
}

// Candles survive a restart, so indicators continue where they were.
func TestCandlesSurviveRestart(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", sma2Cross10)
	h.mustEval(
		evalTick("EVAL:A", 5, "15:00:10"),
		evalTick("EVAL:A", 5, "15:01:10"),
		evalTick("EVAL:A", 30, "15:02:10"),
	)
	h.restart()
	h.mustEval(evalTick("EVAL:A", 30, "15:03:10")) // closes 15:02 at 30 (open candle restored): sma 17.5
	if n := len(h.alertsOf("u1")); n != 1 {
		t.Fatalf("alerts = %d, want 1: history and the open candle must survive the restart", n)
	}
}

// Live symbols warm up from the API, so an indicator is ready at once.
func TestLiveWarmUp(t *testing.T) {
	h := newHarness(t)
	now := time.Now().UTC()
	minute := now.Truncate(time.Minute)
	h.hist.candles = map[string][]market.Candle{"BTC/USD 1min": {
		{Start: minute.Add(-3 * time.Minute), Close: 10},
		{Start: minute.Add(-2 * time.Minute), Close: 20},
		{Start: minute.Add(-time.Minute), Close: 30},
	}}
	h.rule("u1", `{"name":"w","symbols":["BTC/USD"],"condition":
		{"left":{"indicator":{"name":"sma","interval":"1min","time_period":2}},"op":"gt","right":{"value":20}}}`)
	deadline := time.Now().Add(3 * time.Second)
	for len(h.alertsOf("u1")) == 0 && time.Now().Before(deadline) {
		h.eng.Live(Tick{Symbol: "BTC/USD", Price: 31, Time: time.Now().UTC()})
		time.Sleep(20 * time.Millisecond)
	}
	as := h.alertsOf("u1")
	if len(as) != 1 || as[0].Values["sma(1min,time_period=2)"] != 25.0 {
		t.Fatalf("alerts = %+v, want one with sma 25 from the warm-up candles", as)
	}
}

func TestBadIndicatorParamsRejectedAtCreate(t *testing.T) {
	h := newHarness(t)
	_, err := h.rules.Create(context.Background(), "u1", []byte(`{"name":"x","symbols":["EVAL:A"],"condition":
		{"left":{"indicator":{"name":"rsi","interval":"1min","time_period":0}},"op":"lt","right":{"value":30}}}`))
	if err == nil {
		t.Fatal("time_period 0 must be rejected when the rule is created")
	}
}
