package engine

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
	"weak"

	"github.com/bardrop/alert-engine/app/market"
)

// savedSymbol reads the symbol_state row of name.
func (h *harness) savedSymbol(name string) (st symbolState, ok bool) {
	h.t.Helper()
	var raw string
	err := h.conn.QueryRow(`SELECT state FROM symbol_state WHERE symbol = ?`, name).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return st, false
	}
	if err != nil {
		h.t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(raw), &st); err != nil {
		h.t.Fatal(err)
	}
	return st, true
}

func (h *harness) blockRows(name string) int {
	h.t.Helper()
	var n int
	if err := h.conn.QueryRow(`SELECT count(*) FROM candle_blocks WHERE symbol = ?`, name).Scan(&n); err != nil {
		h.t.Fatal(err)
	}
	return n
}

// held reports whether the loop holds a symbol.
func (h *harness) held(name string) bool {
	var ok bool
	h.inLoop(func(e *Engine, _ *batch) { _, ok = e.symbols[name] })
	return ok
}

func (h *harness) dropIdle() { h.inLoop(func(e *Engine, b *batch) { e.dropIdle(b) }) }

func isValidation(err error) bool {
	var v *ValidationError
	return errors.As(err, &v)
}

// A live symbol goes with its last rule: its candles, price and problems,
// in memory and in the database. A tick still on the way does not bring it
// back.
func TestLiveSymbolGoesWithItsLastRule(t *testing.T) {
	h := newHarness(t)
	h.hist.candles = map[string][]market.Candle{"BTC/USD 1min": liveHistory(10, time.Minute)}
	r := h.rule("u1", smaRule("BTC/USD", "1min", 2))
	h.waitCandles("BTC/USD")
	h.eng.Live(Tick{Symbol: "BTC/USD", Price: 100, Time: time.Now().UTC()})
	h.eng.FeedStatus("BTC/USD", "the price feed refused BTC/USD")
	h.sync()
	if err := h.rules.Delete(context.Background(), "u1", r.ID); err != nil {
		t.Fatal(err)
	}
	h.sync()
	if h.held("BTC/USD") {
		t.Fatal("BTC/USD is still held after its last rule went")
	}
	if _, _, ok := h.eng.LastPrice("BTC/USD"); ok {
		t.Fatal("BTC/USD still has a price")
	}
	if ps := h.eng.Problems(r); len(ps) != 0 {
		t.Fatalf("problems = %+v, want none", ps)
	}
	if _, ok := h.savedSymbol("BTC/USD"); ok || h.blockRows("BTC/USD") != 0 {
		t.Fatalf("BTC/USD rows are still saved: state %v, %d blocks", ok, h.blockRows("BTC/USD"))
	}
	h.eng.Live(Tick{Symbol: "BTC/USD", Price: 101, Time: time.Now().UTC()})
	h.sync()
	if h.held("BTC/USD") {
		t.Fatal("a late live tick brought BTC/USD back")
	}
}

// A warm-up still waiting for a credit when its symbol goes stops without
// paying, and does not bring the symbol back.
func TestWarmUpOfADroppedSymbolStopsUnpaid(t *testing.T) {
	h := newHarness(t)
	h.hist.candles = map[string][]market.Candle{"BTC/USD 1min": liveHistory(10, time.Minute)}
	release := h.hist.hold("BTC/USD 1min 2")
	defer release()
	r := h.rule("u1", smaRule("BTC/USD", "1min", 2))
	h.waitHist("the warm-up never started", func(waiting, _ int) bool { return waiting == 1 })
	if err := h.rules.Delete(context.Background(), "u1", r.ID); err != nil {
		t.Fatal(err)
	}
	h.waitHist("the warm-up goes on after its symbol went", func(_, stopped int) bool { return stopped == 1 })
	release()
	h.sync()
	if n := h.hist.callCount(); n != 0 {
		t.Fatalf("%d paid warm-ups, want 0", n)
	}
	if h.held("BTC/USD") || h.blockRows("BTC/USD") != 0 {
		t.Fatal("the warm-up brought BTC/USD back")
	}
}

// Warm-ups queued behind others for a slot never run once their series
// goes: after a mass delete, the live ones are not stuck behind dead work.
func TestQueuedWarmUpOfADroppedSymbolNeverRuns(t *testing.T) {
	h := newHarness(t)
	gate := make(chan struct{})
	h.hist.gate = gate
	h.hist.candles = map[string][]market.Candle{}
	for i := range warmUpsAtATime + 1 {
		h.hist.candles[fmt.Sprintf("S%d 1min", i)] = liveHistory(10, time.Minute)
	}
	for i := range warmUpsAtATime {
		h.rule("u1", smaRule(fmt.Sprintf("S%d", i), "1min", 2))
	}
	h.waitHist("the first warm-ups never started", func(waiting, _ int) bool { return waiting == warmUpsAtATime })
	queued := h.rule("u1", smaRule(fmt.Sprintf("S%d", warmUpsAtATime), "1min", 2)) // every slot is taken
	h.sync()
	if err := h.rules.Delete(context.Background(), "u1", queued.ID); err != nil {
		t.Fatal(err)
	}
	h.sync()
	close(gate)
	h.waitCalls(warmUpsAtATime)
	time.Sleep(50 * time.Millisecond) // time for a fifth call, if there were one
	if asked := h.hist.askedFor(); len(asked) != warmUpsAtATime || slices.Contains(asked, fmt.Sprintf("S%d 1min 2", warmUpsAtATime)) {
		t.Fatalf("warm-ups asked %q, want only the %d symbols that still have rules", asked, warmUpsAtATime)
	}
}

// An EVAL: symbol with no rule goes after a minute with no tick. Its last
// tick time stays, so an older tick is still out of order, also after a
// restart. A newer one starts it again, with no history.
func TestIdleEvalSymbolGoesAfterAMinute(t *testing.T) {
	h := newHarness(t)
	now := time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)
	h.clock.set(now)
	h.mustEval(minuteTicks("EVAL:A", 0, 5, func(int) float64 { return 1 })...)
	h.clock.set(now.Add(59 * time.Second))
	h.dropIdle()
	if !h.held("EVAL:A") {
		t.Fatal("EVAL:A went before a minute")
	}
	h.clock.set(now.Add(time.Minute))
	h.dropIdle()
	if h.held("EVAL:A") {
		t.Fatal("EVAL:A is still held after a minute idle")
	}
	if _, _, ok := h.eng.LastPrice("EVAL:A"); ok {
		t.Fatal("EVAL:A still has a price")
	}
	last := t0.Add(4 * time.Minute)
	if st, ok := h.savedSymbol("EVAL:A"); !ok || st.Time != last.UnixNano() || !st.NoPrice || st.Open != nil || h.blockRows("EVAL:A") != 0 {
		t.Fatalf("saved %+v (%v) with %d blocks, want only the last tick time %v", st, ok, h.blockRows("EVAL:A"), last)
	}
	if err := h.eval(tick("EVAL:A", 1, 4*time.Minute-time.Second)); !isValidation(err) {
		t.Fatalf("an older tick got %v, want a ValidationError", err)
	}
	h.restart()
	if err := h.eval(tick("EVAL:A", 1, 4*time.Minute-time.Second)); !isValidation(err) {
		t.Fatalf("after a restart an older tick got %v, want a ValidationError", err)
	}
	if _, _, ok := h.eng.LastPrice("EVAL:A"); ok {
		t.Fatal("after a restart EVAL:A has a price")
	}
	h.mustEval(tick("EVAL:A", 2, 4*time.Minute))
	h.inLoop(func(e *Engine, _ *batch) {
		if n := len(e.symbols["EVAL:A"].series["1min"].closed); n != 0 {
			t.Errorf("EVAL:A came back with %d candles, want none", n)
		}
		if _, ok := e.evalLast["EVAL:A"]; ok {
			t.Error("EVAL:A is back, but its dropped mark is still kept")
		}
	})
	if p, _, ok := h.eng.LastPrice("EVAL:A"); !ok || p != 2 {
		t.Fatalf("LastPrice = %v %v, want 2", p, ok)
	}
}

// Each tick starts the idle minute again.
func TestTickKeepsAnEvalSymbol(t *testing.T) {
	h := newHarness(t)
	now := time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)
	h.clock.set(now)
	h.mustEval(tick("EVAL:A", 1, 0))
	h.clock.set(now.Add(50 * time.Second))
	h.mustEval(tick("EVAL:A", 1, time.Second))
	h.clock.set(now.Add(100 * time.Second))
	h.dropIdle()
	if !h.held("EVAL:A") {
		t.Fatal("EVAL:A went 50 s after its last tick")
	}
	h.clock.set(now.Add(110 * time.Second))
	h.dropIdle()
	if h.held("EVAL:A") {
		t.Fatal("EVAL:A is still held a minute after its last tick")
	}
}

// When the last rule on an EVAL: symbol goes, its idle minute starts.
func TestRuleRemovalStartsTheIdleMinute(t *testing.T) {
	h := newHarness(t)
	now := time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)
	h.clock.set(now)
	r := h.rule("u1", gtZero)
	h.mustEval(tick("EVAL:A", 1, 0))
	h.clock.set(now.Add(5 * time.Minute))
	h.dropIdle()
	if !h.held("EVAL:A") {
		t.Fatal("EVAL:A went while a rule reads it")
	}
	if err := h.rules.Delete(context.Background(), "u1", r.ID); err != nil {
		t.Fatal(err)
	}
	h.sync()
	h.clock.set(now.Add(5*time.Minute + 59*time.Second))
	h.dropIdle()
	if !h.held("EVAL:A") {
		t.Fatal("EVAL:A went less than a minute after its rule")
	}
	h.clock.set(now.Add(6 * time.Minute))
	h.dropIdle()
	if h.held("EVAL:A") {
		t.Fatal("EVAL:A is still held a minute after its last rule went")
	}
}

// A rule made within the minute keeps the symbol and reads its earlier
// ticks.
func TestRuleWithinTheMinuteKeepsTheTicks(t *testing.T) {
	h := newHarness(t)
	now := time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)
	h.clock.set(now)
	h.mustEval(evalTick("EVAL:A", 5, "15:00:10"), evalTick("EVAL:A", 5, "15:01:10"), evalTick("EVAL:A", 30, "15:02:10"))
	h.clock.set(now.Add(30 * time.Second))
	h.rule("u1", strings.Replace(sma2Above("a", 10), "XYZ", "EVAL:A", 1))
	h.clock.set(now.Add(5 * time.Minute))
	h.dropIdle()
	if !h.held("EVAL:A") {
		t.Fatal("EVAL:A went though a rule reads it")
	}
	h.mustEval(evalTick("EVAL:A", 30, "15:03:10")) // closes 15:02 at 30: sma(5, 30) = 17.5
	if as := h.alertsOf("u1"); len(as) != 1 || as[0].Values["sma(1min,time_period=2)"] != 17.5 {
		t.Fatalf("alerts = %+v, want one with sma 17.5 from the ticks sent before the rule", as)
	}
}

// A restart counts as idle: an EVAL: symbol no rule reads is not loaded,
// but its last tick time is.
func TestEvalSymbolWithoutRulesIsNotLoaded(t *testing.T) {
	h := newHarness(t)
	h.mustEval(minuteTicks("EVAL:B", 0, 3, func(int) float64 { return 1 })...)
	h.restart()
	if h.held("EVAL:B") {
		t.Fatal("EVAL:B was loaded though no rule reads it")
	}
	if st, ok := h.savedSymbol("EVAL:B"); !ok || !st.NoPrice || st.Time != t0.Add(2*time.Minute).UnixNano() || h.blockRows("EVAL:B") != 0 {
		t.Fatalf("saved %+v (%v) with %d blocks, want only the last tick time", st, ok, h.blockRows("EVAL:B"))
	}
	if err := h.eval(tick("EVAL:B", 1, time.Minute)); !isValidation(err) {
		t.Fatalf("an older tick got %v, want a ValidationError", err)
	}
}

// Saved rows of symbols no rule reads (left by an older version) go at boot.
func TestUnusedRowsGoAtBoot(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", sma2Cross10)
	h.mustEval(minuteTicks("EVAL:A", 0, 3, func(int) float64 { return 1 })...)
	// OLD has 200 full blocks: many pages, which go back to the file.
	if _, err := h.conn.Exec(`INSERT INTO symbol_state (symbol, state) SELECT 'OLD', state FROM symbol_state WHERE symbol = 'EVAL:A';
		WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 200)
		INSERT INTO candle_blocks SELECT 'OLD', '1min', i, zeroblob(64 * 24) FROM n`); err != nil {
		t.Fatal(err)
	}
	h.restart()
	if _, ok := h.savedSymbol("OLD"); ok || h.blockRows("OLD") != 0 {
		t.Fatalf("OLD rows are still saved: state %v, %d blocks", ok, h.blockRows("OLD"))
	}
	var free int
	if err := h.conn.QueryRow(`PRAGMA freelist_count`).Scan(&free); err != nil || free != 0 {
		t.Fatalf("free pages = %d (%v), want 0: the file gives them back", free, err)
	}
	if h.blockRows("EVAL:A") == 0 {
		t.Fatal("EVAL:A lost its candles")
	}
}

// The loop looks for idle symbols by itself.
func TestRunDropsIdleSymbols(t *testing.T) {
	h := newHarness(t, func(e *Engine) { e.idleEvery = 5 * time.Millisecond })
	now := time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)
	h.clock.set(now)
	h.mustEval(tick("EVAL:A", 1, 0))
	h.clock.set(now.Add(time.Minute))
	deadline := time.Now().Add(3 * time.Second)
	for h.held("EVAL:A") {
		if time.Now().After(deadline) {
			t.Fatal("the loop did not drop the idle EVAL:A")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// After a big drop the memory goes back to the OS and the free pages back to
// the file, at most once a minute.
func TestBigDropGivesMemoryBack(t *testing.T) {
	h := newHarness(t, func(e *Engine) { e.freeAfter = 100 })
	now := time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)
	h.clock.set(now)
	h.mustEval(minuteTicks("EVAL:A", 0, 300, func(i int) float64 { return float64(i) })...)
	h.mustEval(minuteTicks("EVAL:B", 0, 300, func(i int) float64 { return float64(i) })...)
	h.clock.set(now.Add(2 * time.Minute))
	h.inLoop(func(e *Engine, b *batch) { e.drop(e.symbols["EVAL:A"], b) })
	h.sync()
	waitGaveBack := func(n int32) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for h.gaveBack.Load() != n {
			if time.Now().After(deadline) {
				t.Fatalf("memory went back %d times, want %d", h.gaveBack.Load(), n)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	waitGaveBack(1)
	var free int
	if err := h.conn.QueryRow(`PRAGMA freelist_count`).Scan(&free); err != nil || free != 0 {
		t.Fatalf("free pages = %d (%v), want 0 after the drop", free, err)
	}
	h.clock.set(now.Add(2*time.Minute + 59*time.Second))
	h.inLoop(func(e *Engine, b *batch) { e.drop(e.symbols["EVAL:B"], b) })
	h.sync()
	time.Sleep(50 * time.Millisecond)
	waitGaveBack(1) // not twice in a minute
	h.clock.set(now.Add(3 * time.Minute))
	h.mustEval(tick("EVAL:C", 1, 0)) // a later batch gives back what is left
	waitGaveBack(2)
	h.clock.set(now.Add(5 * time.Minute))
	h.mustEval(tick("EVAL:C", 1, time.Second))
	time.Sleep(50 * time.Millisecond)
	waitGaveBack(2) // nothing more was dropped
}

// Cutting and dropping series counts toward giving memory back too.
func TestPruneGivesMemoryBack(t *testing.T) {
	h := newHarness(t, func(e *Engine) { e.freeAfter = 100 })
	now := time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)
	h.clock.set(now)
	h.hist.candles = map[string][]market.Candle{
		"BTC/USD 1min": liveHistory(300, time.Minute),
		"BTC/USD 5min": liveHistory(300, 5*time.Minute),
	}
	h.rule("u1", smaRule("BTC/USD", "1min", 2))
	big := h.rule("u2", smaRule("BTC/USD", "1min", 200))
	five := h.rule("u3", smaRule("BTC/USD", "5min", 200))
	h.waitSeries("BTC/USD", "1min", "want 200 candles", func(sr *series) bool { return sr != nil && len(sr.closed) == 200 })
	h.waitSeries("BTC/USD", "5min", "want 200 candles", func(sr *series) bool { return sr != nil && len(sr.closed) == 200 })
	for i, r := range []struct{ user, id string }{{"u2", big.ID}, {"u3", five.ID}} {
		h.clock.set(now.Add(time.Duration(i+1) * time.Hour))
		if err := h.rules.Delete(context.Background(), r.user, r.id); err != nil {
			t.Fatal(err)
		}
		h.sync()
		deadline := time.Now().Add(3 * time.Second)
		for h.gaveBack.Load() != int32(i+1) {
			if time.Now().After(deadline) {
				t.Fatalf("after removing rule %d memory went back %d times, want %d", i+1, h.gaveBack.Load(), i+1)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
}

// Saved candles of a series no rule reads any more (left by an older
// version) go at boot.
func TestLoadDropsSeriesNoRuleReads(t *testing.T) {
	h := newHarness(t)
	h.hist.candles = map[string][]market.Candle{
		"BTC/USD 1min": liveHistory(10, time.Minute),
		"BTC/USD 5min": liveHistory(10, 5*time.Minute),
	}
	h.rule("u1", smaRule("BTC/USD", "1min", 2))
	five := h.rule("u2", smaRule("BTC/USD", "5min", 2))
	h.waitSeries("BTC/USD", "5min", "want 2 candles", func(sr *series) bool { return sr != nil && len(sr.closed) == 2 })
	h.shutdown()
	raw, err := sql.Open("sqlite", "file:"+h.path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Exec(`DELETE FROM rules WHERE rule_id = ?`, five.ID); err != nil {
		t.Fatal(err)
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}
	h.hist.mu.Lock()
	h.hist.err = errors.New("offline")
	h.hist.mu.Unlock()
	h.boot()
	if got := h.savedCandles("BTC/USD", "5min"); len(got) != 0 {
		t.Fatalf("saved 5min candles %+v, want none", got)
	}
	if got := h.savedCandles("BTC/USD", "1min"); len(got) != 2 {
		t.Fatalf("saved 1min candles %+v, want 2", got)
	}
}

// The boot log tells how long each load step took, in one line.
func TestLoadLogsItsSteps(t *testing.T) {
	h := newHarness(t)
	var line map[string]any
	for _, l := range strings.Split(h.logs.String(), "\n") {
		if strings.Contains(l, `"msg":"engine loaded"`) {
			if err := json.Unmarshal([]byte(l), &line); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, k := range []string{"rules", "symbols", "candles", "convert_ms", "symbols_ms", "candles_ms", "rule_states_ms", "rules_ms", "save_ms", "total_ms"} {
		if _, ok := line[k].(float64); !ok {
			t.Errorf("engine loaded line %v has no number %q", line, k)
		}
	}
}

// A rule on a dropped EVAL: symbol brings it back with no price, and its
// ticks stay in order, also after a restart.
func TestRuleOnADroppedEvalSymbolKeepsTheOrder(t *testing.T) {
	h := newHarness(t)
	now := time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)
	h.clock.set(now)
	h.mustEval(tick("EVAL:A", 1, time.Minute))
	h.clock.set(now.Add(time.Minute))
	h.dropIdle()
	h.rule("u1", gtZero)
	h.inLoop(func(e *Engine, b *batch) {
		if _, ok := e.evalLast["EVAL:A"]; ok {
			t.Error("EVAL:A is back, but its dropped mark is still kept")
		}
		b.touchSymbol(e.symbols["EVAL:A"]) // saved as it is now: no price
	})
	for range 2 {
		if err := h.eval(tick("EVAL:A", 1, 0)); !isValidation(err) {
			t.Fatalf("an older tick got %v, want a ValidationError", err)
		}
		if _, _, ok := h.eng.LastPrice("EVAL:A"); ok {
			t.Fatal("EVAL:A has a price before a new tick")
		}
		h.restart()
	}
	h.mustEval(tick("EVAL:A", 3, time.Minute))
	if as := h.alertsOf("u1"); len(as) != 1 {
		t.Fatalf("alerts = %d, want 1", len(as))
	}
}

// A symbol dropped and made again in one batch is saved as made again.
func TestDropAndComeBackInOneBatch(t *testing.T) {
	h := newHarness(t)
	h.mustEval(minuteTicks("EVAL:A", 0, 3, func(int) float64 { return 1 })...)
	h.inLoop(func(e *Engine, b *batch) {
		e.drop(e.symbols["EVAL:A"], b)
		e.tick(tick("EVAL:A", 7, 5*time.Minute), b)
		e.tick(tick("EVAL:A", 8, 6*time.Minute), b) // closes the 5th minute
	})
	if st, ok := h.savedSymbol("EVAL:A"); !ok || st.NoPrice || st.Price != 8 {
		t.Fatalf("saved %+v (%v), want the new state with price 8", st, ok)
	}
	if got := h.savedCandles("EVAL:A", "1min"); len(got) != 1 || got[0].close != 7 {
		t.Fatalf("saved candles %+v, want the one closed after it came back", got)
	}
	if p, _, ok := h.eng.LastPrice("EVAL:A"); !ok || p != 8 {
		t.Fatalf("LastPrice = %v %v, want 8", p, ok)
	}
}

// A symbol dropped in the batch of its tick has no price and only its last
// tick time saved.
func TestDropInTheBatchOfATick(t *testing.T) {
	h := newHarness(t)
	h.mustEval(tick("EVAL:B", 1, 0))
	h.inLoop(func(e *Engine, b *batch) {
		e.tick(tick("EVAL:B", 2, time.Second), b)
		e.drop(e.symbols["EVAL:B"], b)
	})
	if _, _, ok := h.eng.LastPrice("EVAL:B"); ok {
		t.Fatal("EVAL:B has a price after it was dropped")
	}
	if st, ok := h.savedSymbol("EVAL:B"); !ok || !st.NoPrice || st.Time != t0.Add(time.Second).UnixNano() {
		t.Fatalf("saved %+v (%v), want only the last tick time", st, ok)
	}
}

// A dropped symbol is not held by the arrays the loop reuses from batch to
// batch: its memory can go back to the OS.
func TestDroppedSymbolIsCollected(t *testing.T) {
	h := newHarness(t)
	r := h.rule("u1", gtZero)
	h.mustEval(minuteTicks("EVAL:A", 0, 10, func(int) float64 { return 1 })...) // a batch with its slot and symbol
	if err := h.rules.Delete(context.Background(), "u1", r.ID); err != nil {
		t.Fatal(err)
	}
	var gone weak.Pointer[symbol]
	h.inLoop(func(e *Engine, b *batch) {
		gone = weak.Make(e.symbols["EVAL:A"])
		e.drop(e.symbols["EVAL:A"], b)
	})
	h.sync()
	runtime.GC()
	if gone.Value() != nil {
		t.Fatal("the dropped EVAL:A is still reachable")
	}
}

// An answered eval request is not held either: its ticks can go.
func TestAnsweredTicksAreCollected(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	hold, busy := make(chan struct{}), make(chan struct{})
	go func() { _ = h.eng.send(ctx, probe(func(*Engine, *batch) { close(busy); <-hold })) }()
	<-busy // the loop waits: the next two requests land in one batch
	var sent [2]weak.Pointer[Tick]
	done := make(chan error, 2)
	for i, sym := range []string{"EVAL:A", "EVAL:B"} {
		ticks := minuteTicks(sym, 0, 10, func(int) float64 { return 1 })
		sent[i] = weak.Make(&ticks[0])
		go func() { _, err := h.eng.Eval(ctx, ticks); done <- err }()
	}
	for len(h.eng.events) < 2 {
		time.Sleep(time.Millisecond)
	}
	close(hold)
	for range 2 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	h.sync() // a new batch: it reuses the arrays
	runtime.GC()
	for i, w := range sent {
		if w.Value() != nil {
			t.Fatalf("the ticks of request %d are still reachable", i)
		}
	}
}
