package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/bardrop/alert-engine/app/condition"
	"github.com/bardrop/alert-engine/app/market"
)

// fakeHistory serves warm-up candles for live symbols.
type fakeHistory struct {
	mu      sync.Mutex
	candles map[string][]market.Candle // by symbol + " " + interval
	calls   int
	asked   []string                 // "symbol interval n" of each call
	busy    int                      // the first calls fail with a 429
	err     error                    // when set, every call fails with it
	gate    chan struct{}            // when set, calls wait until it is closed
	gates   map[string]chan struct{} // calls for "symbol interval n" wait until it is closed
	waiting int                      // calls that waited at a gate, as for a credit
	stopped int                      // calls whose context ended first: they spent nothing
	times   []time.Time              // when each call that counts came
}

func (f *fakeHistory) TimeSeries(ctx context.Context, symbol, interval string, n int) ([]market.Candle, error) {
	f.mu.Lock()
	gate := f.gates[fmt.Sprint(symbol, " ", interval, " ", n)]
	f.mu.Unlock()
	for _, g := range []chan struct{}{f.gate, gate} {
		if g == nil {
			continue
		}
		f.mu.Lock()
		f.waiting++
		f.mu.Unlock()
		select {
		case <-g:
		case <-ctx.Done():
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := ctx.Err(); err != nil { // the limiter checks the context before it spends
		f.stopped++
		return nil, err
	}
	f.calls++
	f.asked = append(f.asked, fmt.Sprint(symbol, " ", interval, " ", n))
	f.times = append(f.times, time.Now())
	if f.err != nil {
		return nil, f.err
	}
	if f.calls <= f.busy {
		return nil, &market.APIError{Code: 429, Message: "too many requests"}
	}
	c, ok := f.candles[symbol+" "+interval]
	if !ok {
		return nil, errors.New("no data")
	}
	return c[max(0, len(c)-n):], nil
}

// hold makes the calls for "symbol interval n" wait until the returned
// func is called.
func (f *fakeHistory) hold(call string) (release func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.gates == nil {
		f.gates = map[string]chan struct{}{}
	}
	g := make(chan struct{})
	f.gates[call] = g
	return sync.OnceFunc(func() { close(g) })
}

func (f *fakeHistory) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// waitHist returns once ok holds for the calls waiting at a gate and the
// calls stopped by their context.
func (h *harness) waitHist(want string, ok func(waiting, stopped int) bool) {
	h.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		h.hist.mu.Lock()
		done := ok(h.hist.waiting, h.hist.stopped)
		h.hist.mu.Unlock()
		if done {
			return
		}
		if time.Now().After(deadline) {
			h.t.Fatal(want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// waitCandles returns once candles of symbol are saved.
func (h *harness) waitCandles(symbol string) {
	h.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		h.sync()
		var n int
		if err := h.conn.QueryRow(`SELECT COUNT(*) FROM candle_blocks WHERE symbol = ?`, symbol).Scan(&n); err != nil {
			h.t.Fatal(err)
		}
		if n > 0 {
			return
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("no candles of %s saved", symbol)
		}
		time.Sleep(10 * time.Millisecond)
	}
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

// ns is at as unix nanoseconds, the time unit of a candle.
func ns(hhmmss string) int64 { return at(hhmmss).UnixNano() }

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

// An indicator crossing is true only on the tick that closes the candle where
// it crossed; on the next ticks it is false (the organizers' answer). Inside
// "all", the other side must hold on that same tick.
func TestCrossIsTrueOnlyOnTheClosingTick(t *testing.T) {
	h := newHarness(t)
	crossAnd := func(minPrice int) string {
		return fmt.Sprintf(`{"name":"cross","symbols":["EVAL:C"],"condition":{"all":[
		{"left":{"indicator":{"name":"sma","interval":"1min","time_period":2}},"op":"crosses_above","right":{"value":10}},
		{"left":{"price":{}},"op":"gt","right":{"value":%d}}]}}`, minPrice)
	}
	h.rule("u1", crossAnd(0))
	h.rule("u2", crossAnd(25)) // price is 20 on the closing tick, 30 only on the next one
	h.mustEval(
		evalTick("EVAL:C", 5, "15:00:10"),
		evalTick("EVAL:C", 5, "15:01:10"),  // closes 15:00 at 5
		evalTick("EVAL:C", 20, "15:02:10"), // closes 15:01 at 5: sma 5
		evalTick("EVAL:C", 20, "15:03:10"), // closes 15:02 at 20: sma 12.5 crosses 10
		evalTick("EVAL:C", 30, "15:03:20"), // same candle: no cross now
		evalTick("EVAL:C", 40, "15:04:10"), // closes 15:03 at 30: sma 25, still above
	)
	if as := h.alertsOf("u1"); len(as) != 1 || !as[0].TriggeredAt.Equal(at("15:03:10")) {
		t.Fatalf("u1 alerts = %+v, want one at 15:03:10, the closing tick", as)
	}
	if as := h.alertsOf("u2"); len(as) != 0 {
		t.Fatalf("u2 alerts = %+v, want none: the cross was over when the price passed 25", as)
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
	awayFromEdge(time.Minute)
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

// newSeries is a series with one SMA instance, for candle tests.
func newSeries(t *testing.T, interval string, period int) *series {
	t.Helper()
	if _, ok := condition.IntervalDuration(interval); !ok {
		t.Fatalf("bad interval %q", interval)
	}
	sr := newSymbol("EVAL:T").ensureSeries(interval)
	spec := condition.IndicatorSpec{Name: "sma", Interval: interval, Params: map[string]string{"time_period": strconv.Itoa(period)}}
	if err := sr.ensure(spec); err != nil {
		t.Fatal(err)
	}
	return sr
}

func closes(sr *series) []float64 {
	out := make([]float64, len(sr.closed))
	for i, c := range sr.closed {
		out[i] = c.close
	}
	return out
}

func sma(sr *series) (float64, bool) {
	for _, in := range sr.inds {
		return in.ind.Value("")
	}
	return 0, false
}

// A price for an older minute is a correction: it sets the close of that
// minute's closed candle, the indicators are rebuilt on it, and the candle is
// saved again.
func TestLateMinuteCorrectsClosedCandle(t *testing.T) {
	sr := newSeries(t, "1min", 2)
	sr.add(at("15:00:00"), 1)
	sr.add(at("15:01:00"), 2)
	sr.add(at("15:02:00"), 3) // closes 15:01 at 2: sma 1.5
	if !sr.add(at("15:01:00"), 6) {
		t.Fatal("a late price that changes a closed candle must report it")
	}
	if got := closes(sr); !slices.Equal(got, []float64{1, 6}) {
		t.Fatalf("closes = %v, want [1 6]", got)
	}
	if v, ok := sma(sr); !ok || v != 3.5 {
		t.Fatalf("sma = %v %v, want 3.5 from the corrected close", v, ok)
	}
	if sr.open.close != 3 {
		t.Fatalf("open close = %v, want 3: a correction is not the current price", sr.open.close)
	}
	if c := sr.added[len(sr.added)-1]; c.start != at("15:01:00").UnixNano() || c.close != 6 {
		t.Fatalf("last added = %+v, want the corrected 15:01 candle so it is saved", c)
	}
	if sr.add(at("15:01:00"), 6) {
		t.Fatal("the same close again changes nothing")
	}
}

// In a full series a late price that fills a gap pushes the oldest candle
// out; one older than every kept candle changes nothing.
func TestLateMinuteFillsGapInAFullSeries(t *testing.T) {
	sr := newSeries(t, "1min", 2)
	sr.resize(3)
	for _, m := range []string{"15:00:00", "15:01:00", "15:03:00", "15:04:00"} {
		sr.add(at(m), 1)
	}
	// Full: 15:00, 15:01 and 15:03 closed; 15:04 open.
	if !sr.add(at("15:02:00"), 5) {
		t.Fatal("a late price in a gap must fill it")
	}
	var got []string
	for _, c := range sr.closed {
		got = append(got, time.Unix(0, c.start).UTC().Format("15:04"))
	}
	if !slices.Equal(got, []string{"15:01", "15:02", "15:03"}) || !sr.trimmed || cap(sr.closed) != 3 {
		t.Fatalf("closed = %v (trimmed %v, array of %d), want 15:01 to 15:03 in an array of 3", got, sr.trimmed, cap(sr.closed))
	}
	if v, ok := sma(sr); !ok || v != 3 {
		t.Fatalf("sma = %v %v, want 3: rebuilt on the kept closes 1, 5, 1", v, ok)
	}
	if sr.add(at("15:00:30"), 9) {
		t.Fatal("a price older than every kept candle must change nothing")
	}
}

// A series cut to keep fewer candles rebuilds its indicators on what is
// left, as a restart would: an EMA remembers every close it was fed.
func TestResizeRebuildsOnWhatIsKept(t *testing.T) {
	sr := newSymbol("EVAL:T").ensureSeries("1min")
	spec := condition.IndicatorSpec{Name: "ema", Interval: "1min", Output: "ema", Params: map[string]string{"time_period": "5"}}
	if err := sr.ensure(spec); err != nil {
		t.Fatal(err)
	}
	for i := range 100 {
		sr.push(candle{start: at("00:00:00").Add(time.Duration(i) * time.Minute).UnixNano(), close: float64(i % 7)})
	}
	if cut := sr.resize(20); cut != 80 || len(sr.closed) != 20 || cap(sr.closed) != 20 {
		t.Fatalf("cut %d, kept %d in an array of %d; want 80, 20 and 20", cut, len(sr.closed), cap(sr.closed))
	}
	restored, err := newInstance(spec, sr.closed)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := sr.inds[instanceKey(spec)].ind.Value("ema")
	want, _ := restored.ind.Value("ema")
	if got != want {
		t.Fatalf("ema after the cut %v, after a restart %v: want the same", got, want)
	}
}

// A candle's close comes from its last minute: a late price for an earlier
// minute of it changes nothing, a later one is the new close.
func TestLateMinuteKeepsCloseOfLaterMinute(t *testing.T) {
	sr := newSeries(t, "5min", 1)
	sr.add(at("15:01:00"), 1)
	sr.add(at("15:03:00"), 2)
	sr.add(at("15:05:00"), 3) // closes 15:00 at 2, from 15:03
	if sr.add(at("15:02:00"), 9) {
		t.Fatal("15:02 is before 15:03: the close must stay")
	}
	if !sr.add(at("15:04:00"), 7) {
		t.Fatal("15:04 is after 15:03: it is the candle's new close")
	}
	if got := closes(sr); !slices.Equal(got, []float64{7}) {
		t.Fatalf("closes = %v, want [7]", got)
	}
	if sr.add(at("15:03:00"), 8) {
		t.Fatal("15:03 is now before 15:04: the close must stay")
	}
}

// In the open candle too, an older minute does not replace the close.
func TestLateMinuteInOpenCandleKeepsClose(t *testing.T) {
	sr := newSeries(t, "5min", 1)
	sr.add(at("15:01:00"), 1)
	sr.add(at("15:03:00"), 3)
	if sr.add(at("15:02:00"), 9) || sr.open.close != 3 {
		t.Fatalf("open close = %v, want 3 from 15:03", sr.open.close)
	}
}

// A late price for a minute that had no candle (no ticks then) fills the gap.
func TestLateMinuteFillsGap(t *testing.T) {
	sr := newSeries(t, "1min", 2)
	sr.add(at("15:00:00"), 1)
	sr.add(at("15:02:00"), 3) // closes 15:00; 15:01 had no ticks
	sr.add(at("15:03:00"), 4) // closes 15:02
	if !sr.add(at("15:01:00"), 2) {
		t.Fatal("filling a gap changes the history")
	}
	if got := closes(sr); !slices.Equal(got, []float64{1, 2, 3}) {
		t.Fatalf("closes = %v, want [1 2 3]", got)
	}
	if v, _ := sma(sr); v != 2.5 {
		t.Fatalf("sma = %v, want 2.5", v)
	}
}

// After a restart the saved open candle can be older than the API's candles.
// The API closed that bucket already, so its candles win: the stale open
// candle is dropped instead of closing later with an old price.
func TestWarmDropsStaleOpenCandle(t *testing.T) {
	sr := newSeries(t, "1min", 2)
	sr.add(at("15:00:00"), 1) // open at 15:00, then the process was down
	sr.warm([]candle{{start: ns("15:00:00"), close: 10}, {start: ns("15:01:00"), close: 20}, {start: ns("15:02:00"), close: 30}})
	if sr.open != nil {
		t.Fatalf("open = %+v, want none: the API closed that bucket", sr.open)
	}
	sr.add(at("15:03:00"), 40)
	sr.add(at("15:04:00"), 50) // closes 15:03
	if got := closes(sr); !slices.Equal(got, []float64{10, 20, 30, 40}) {
		t.Fatalf("closes = %v, want [10 20 30 40]", got)
	}
	if v, _ := sma(sr); v != 35 {
		t.Fatalf("sma = %v, want 35", v)
	}
}

// The open candle stays when the API has nothing at or after its bucket.
func TestWarmKeepsCurrentOpenCandle(t *testing.T) {
	sr := newSeries(t, "1min", 2)
	sr.add(at("15:02:00"), 3)
	sr.warm([]candle{{start: ns("15:00:00"), close: 1}, {start: ns("15:01:00"), close: 2}})
	if sr.open == nil || sr.open.close != 3 {
		t.Fatalf("open = %+v, want the 15:02 candle at 3", sr.open)
	}
	sr.add(at("15:03:00"), 4)
	if got := closes(sr); !slices.Equal(got, []float64{1, 2, 3}) {
		t.Fatalf("closes = %v, want [1 2 3]", got)
	}
}

// live sends a live tick for minute (the WebSocket timestamp) that arrived
// at arrived.
func (h *harness) live(sym string, price float64, minute, arrived string) {
	h.eng.Live(Tick{Symbol: sym, Price: price, Time: at(arrived), Minute: at(minute)})
}

// sync returns once every event sent so far is applied and committed: the
// loop takes events in order.
func (h *harness) sync() { h.mustEval() }

func sma2Above(name string, above int) string {
	return fmt.Sprintf(`{"name":%q,"symbols":["XYZ"],"condition":
		{"left":{"indicator":{"name":"sma","interval":"1min","time_period":2}},"op":"gt","right":{"value":%d}}}`, name, above)
}

// A live tick goes in the candle of its minute (the WebSocket timestamp), not
// of its arrival; triggered_at is its arrival.
func TestLiveTickUsesItsMinuteForCandles(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", `{"name":"l","symbols":["XYZ"],"condition":
		{"left":{"indicator":{"name":"sma","interval":"1min","time_period":1}},"op":"gt","right":{"value":5}}}`)
	h.live("XYZ", 1, "15:00:00", "15:00:10")
	h.live("XYZ", 9, "15:00:00", "15:01:00") // arrives as 15:01 starts, but is the 15:00 price
	h.live("XYZ", 2, "15:01:00", "15:01:01") // closes 15:00 at 9
	h.sync()
	as := h.alertsOf("u1")
	if len(as) != 1 || !as[0].TriggeredAt.Equal(at("15:01:01")) || as[0].Values["sma(1min,time_period=1)"] != 9.0 {
		t.Fatalf("alerts = %+v, want one at 15:01:01 with sma 9", as)
	}
}

// A late price for an older minute corrects that minute's candle but is not
// the current price. Rules are checked at once when it changes an indicator.
// The correction and the minute clock survive a restart.
func TestLateLiveTickCorrectsCandle(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", sma2Above("above4", 4))
	h.rule("u2", sma2Above("above5", 5))
	h.live("XYZ", 1, "15:00:00", "15:00:10")
	h.live("XYZ", 2, "15:01:00", "15:01:10") // closes 15:00 at 1
	h.live("XYZ", 3, "15:02:00", "15:02:10") // closes 15:01 at 2: sma 1.5
	h.live("XYZ", 8, "15:01:00", "15:02:20") // late: 15:01 closes at 8, sma 4.5
	h.sync()
	as := h.alertsOf("u1")
	if len(as) != 1 || !as[0].TriggeredAt.Equal(at("15:02:20")) || as[0].Values["sma(1min,time_period=2)"] != 4.5 {
		t.Fatalf("alerts = %+v, want one at 15:02:20 with sma 4.5", as)
	}
	if p, _, _ := h.eng.LastPrice("XYZ"); p != 3 {
		t.Fatalf("price = %v, want 3: a late price is not the current one", p)
	}
	h.restart()
	h.live("XYZ", 8, "15:01:00", "15:02:30") // still late after the restart
	h.sync()
	if p, _, _ := h.eng.LastPrice("XYZ"); p != 3 {
		t.Fatalf("price after restart = %v, want 3: the minute clock must be saved", p)
	}
	h.live("XYZ", 3, "15:03:00", "15:03:10") // closes 15:02 at 3: sma (8+3)/2 = 5.5
	h.sync()
	if n := len(h.alertsOf("u2")); n != 1 {
		t.Fatalf("above5 alerts = %d, want 1: the corrected close must be saved", n)
	}
	if n := len(h.alertsOf("u1")); n != 1 {
		t.Fatalf("above4 alerts = %d, want still 1", n)
	}
}

// A symbol that got a warm-up but no tick has no price, also after a restart.
func TestWarmOnlySymbolHasNoPriceAfterRestart(t *testing.T) {
	h := newHarness(t)
	minute := time.Now().UTC().Truncate(time.Minute)
	h.hist.candles = map[string][]market.Candle{"QQQ 1min": {{Start: minute.Add(-time.Minute), Close: 10}}}
	h.rule("u1", `{"name":"q","symbols":["QQQ"],"condition":
		{"left":{"indicator":{"name":"sma","interval":"1min","time_period":1}},"op":"gt","right":{"value":5}}}`)
	h.waitCandles("QQQ")
	h.restart()
	if p, at, ok := h.eng.LastPrice("QQQ"); ok {
		t.Fatalf("LastPrice = %v at %v, want none: QQQ never ticked", p, at)
	}
}

// Every indicator we accept is ready again right after a restart, so a rule
// that was true stays true: no second alert when the indicator comes back.
func TestLongPeriodStaysReadyAfterRestart(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", `{"name":"long","symbols":["EVAL:L"],"condition":
		{"left":{"indicator":{"name":"sma","interval":"1min","time_period":800}},"op":"gt","right":{"value":0}}}`)
	minutes := func(from, n int) []Tick {
		out := make([]Tick, n)
		for i := range n {
			out[i] = Tick{Symbol: "EVAL:L", Price: 1, Time: t0.Add(time.Duration(from+i) * time.Minute)}
		}
		return out
	}
	h.mustEval(minutes(0, 802)...) // 801 closed candles: sma(800) is ready
	if n := len(h.alertsOf("u1")); n != 1 {
		t.Fatalf("alerts = %d, want 1", n)
	}
	h.restart()
	h.mustEval(minutes(802, 400)...)
	if n := len(h.alertsOf("u1")); n != 1 {
		t.Fatalf("alerts = %d, want 1: sma(800) must be ready again after the restart", n)
	}
}

func smaOn(symbol string) string {
	return fmt.Sprintf(`{"name":"w","symbols":[%q],"condition":
		{"left":{"indicator":{"name":"sma","interval":"1min","time_period":2}},"op":"gt","right":{"value":0}}}`, symbol)
}

// A warm-up that fails (the API is busy) is tried again until it works.
func TestWarmUpRetriesUntilItWorks(t *testing.T) {
	h := newHarness(t)
	h.eng.warmRetry = 5 * time.Millisecond
	minute := time.Now().UTC().Truncate(time.Minute)
	h.hist.busy = 2
	h.hist.candles = map[string][]market.Candle{"RTY 1min": {
		{Start: minute.Add(-2 * time.Minute), Close: 10},
		{Start: minute.Add(-time.Minute), Close: 20},
	}}
	h.rule("u1", smaOn("RTY"))
	h.waitCandles("RTY")
	if n := h.hist.callCount(); n != 3 {
		t.Fatalf("calls = %d, want 3: two busy answers, then the candles", n)
	}
}

// A refused warm-up (such as an unknown symbol) is not tried again.
func TestRefusedWarmUpIsNotRetried(t *testing.T) {
	h := newHarness(t)
	h.eng.warmRetry = 5 * time.Millisecond
	h.hist.err = &market.APIError{Code: 404, Message: "symbol not found"}
	h.rule("u1", smaOn("NOPE"))
	time.Sleep(100 * time.Millisecond)
	if n := h.hist.callCount(); n != 1 {
		t.Fatalf("calls = %d, want 1", n)
	}
}

// A warm-up that keeps failing gives up after maxWarmTries, so a broken pair
// spends a bounded number of credits; its indicators warm from live candles.
func TestWarmUpGivesUp(t *testing.T) {
	h := newHarness(t)
	h.eng.warmRetry = time.Millisecond
	h.hist.busy = 1000
	h.rule("u1", smaOn("BUSY"))
	deadline := time.Now().Add(3 * time.Second)
	for h.hist.callCount() < maxWarmTries && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(600 * time.Millisecond) // more tries would come within this
	if n := h.hist.callCount(); n != maxWarmTries {
		t.Fatalf("calls = %d, want %d", n, maxWarmTries)
	}
}

// waitClose returns once a candle of symbol with this close is saved.
func (h *harness) waitClose(symbol string, close float64) {
	h.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		h.sync()
		if slices.ContainsFunc(h.savedCandles(symbol, "1min"), func(c candle) bool { return c.close == close }) {
			return
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("no candle of %s closed at %v saved", symbol, close)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func sma2CrossAbove(name, symbol string, above int) string {
	return fmt.Sprintf(`{"name":%q,"symbols":[%q],"condition":
		{"left":{"indicator":{"name":"sma","interval":"1min","time_period":2}},"op":"crosses_above","right":{"value":%d}}}`, name, symbol, above)
}

// A late price that corrects a closed candle closes no candle, so a cross is
// held false there, and judged from the corrected values on. A real cross on
// a closing tick later still fires.
func TestCorrectionIsNotACross(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", sma2CrossAbove("cross4", "XYZ", 4))
	h.live("XYZ", 1, "15:00:00", "15:00:10")
	h.live("XYZ", 2, "15:01:00", "15:01:10") // closes 15:00 at 1
	h.live("XYZ", 3, "15:02:00", "15:02:10") // closes 15:01 at 2: sma 1.5
	h.live("XYZ", 8, "15:01:00", "15:02:20") // late: 15:01 closes at 8, sma 4.5
	h.live("XYZ", 1, "15:03:00", "15:03:10") // closes 15:02 at 3: sma 5.5, no cross from 4.5
	h.sync()
	if as := h.alertsOf("u1"); len(as) != 0 {
		t.Fatalf("alerts = %+v, want none: the sma passed 4 only through a correction", as)
	}
	h.live("XYZ", 1, "15:04:00", "15:04:10") // closes 15:03 at 1: sma 2
	h.live("XYZ", 9, "15:05:00", "15:05:10") // closes 15:04 at 1: sma 1
	h.live("XYZ", 9, "15:06:00", "15:06:10") // closes 15:05 at 9: sma 5, a real cross
	h.sync()
	if as := h.alertsOf("u1"); len(as) != 1 || !as[0].TriggeredAt.Equal(at("15:06:10")) {
		t.Fatalf("alerts = %+v, want one at 15:06:10", as)
	}
}

// A warm-up replaces the history under a rule. The values jump, but nothing
// crossed on a closing tick: a cross is judged from the warm values on.
func TestWarmUpIsNotACross(t *testing.T) {
	h := newHarness(t)
	h.hist.gate = make(chan struct{})
	h.hist.candles = map[string][]market.Candle{"XYZ 1min": {
		{Start: at("15:00:00"), Close: 20}, {Start: at("15:01:00"), Close: 20}}}
	h.rule("u1", sma2CrossAbove("cross10", "XYZ", 10))
	h.live("XYZ", 1, "15:00:00", "15:00:10")
	h.live("XYZ", 1, "15:01:00", "15:01:10") // closes 15:00 at 1
	h.live("XYZ", 1, "15:02:00", "15:02:10") // closes 15:01 at 1: sma 1
	h.sync()
	close(h.hist.gate) // the warm-up arrives: sma 20
	h.waitClose("XYZ", 20)
	h.live("XYZ", 1, "15:02:00", "15:02:30") // closes nothing
	h.sync()
	if as := h.alertsOf("u1"); len(as) != 0 {
		t.Fatalf("alerts = %+v, want none: the sma passed 10 only through the warm-up", as)
	}
}

// A restart rebuilds each indicator from the saved candles, at most
// maxCandles of them. The running engine must compute on the same candles,
// or an EMA(800), which remembers every candle it saw, reads differently
// after a restart and can cross on a tick that closes nothing.
func TestLongHistoryMatchesARestart(t *testing.T) {
	spec := condition.IndicatorSpec{Name: "ema", Interval: "1min", Output: "ema", Params: map[string]string{"time_period": "800"}}
	sr := newSymbol("EVAL:T").ensureSeries("1min")
	if err := sr.ensure(spec); err != nil {
		t.Fatal(err)
	}
	for i := range maxCandles + 500 {
		price := 100.0
		if i < 500 {
			price = 200 // the oldest candles: a restart no longer has them
		}
		sr.push(candle{start: at("00:00:00").Add(time.Duration(i) * time.Minute).UnixNano(), close: price})
	}
	restored, err := newInstance(spec, sr.closed)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := sr.inds[instanceKey(spec)].ind.Value("ema")
	want, _ := restored.ind.Value("ema")
	if got != want {
		t.Fatalf("running ema %v, after a restart %v: want the same", got, want)
	}
}

// A late price stamped before the one that set a closed candle's close
// changes nothing, also after a restart; one stamped after it still corrects
// the close. The time that set each close is saved with the candle.
func TestLateCloseRuleSurvivesRestart(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", `{"name":"c","symbols":["XYZ"],"condition":
		{"left":{"indicator":{"name":"sma","interval":"1min","time_period":1}},"op":"gt","right":{"value":40}}}`)
	h.live("XYZ", 10, "15:00:57", "15:00:58")
	h.live("XYZ", 11, "15:01:05", "15:01:06") // closes 15:00 at 10, set at 15:00:57
	h.restart()
	h.live("XYZ", 50, "15:00:46", "15:01:20") // stamped before 15:00:57: ignored
	h.sync()
	if as := h.alertsOf("u1"); len(as) != 0 {
		t.Fatalf("alerts = %+v, want none: a restart must not let an older price replace the close", as)
	}
	h.live("XYZ", 60, "15:00:59", "15:01:30") // stamped after 15:00:57: corrects 15:00 to 60
	h.sync()
	if as := h.alertsOf("u1"); len(as) != 1 || as[0].Values["sma(1min,time_period=1)"] != 60.0 {
		t.Fatalf("alerts = %+v, want one with sma 60", as)
	}
}

// A live price at 0 or below is a feed glitch, not a price: it is dropped,
// so it cannot fire a "price below" rule.
func TestLiveTickAtZeroOrBelowIsDropped(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", `{"name":"lt5","symbols":["XYZ"],"condition":{"left":{"price":{}},"op":"lt","right":{"value":5}}}`)
	h.live("XYZ", 0, "15:00:00", "15:00:01")
	h.live("XYZ", -1, "15:00:00", "15:00:02")
	h.live("XYZ", 3, "15:00:00", "15:00:03")
	h.sync()
	as := h.alertsOf("u1")
	if len(as) != 1 || as[0].Values["price"] != 3.0 {
		t.Fatalf("alerts = %+v, want one, at price 3: the ticks at 0 and -1 are dropped", as)
	}
}

// A candle is three 8-byte numbers: memory is candles × 24 B.
func TestCandleIs24Bytes(t *testing.T) {
	if n := unsafe.Sizeof(candle{}); n != 24 {
		t.Fatalf("a candle takes %d B, want 24", n)
	}
}
