package engine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/bardrop/alert-engine/app/market"
)

// liveHistory is n closed candles of length d that end before the current
// one, with closes 1 to n.
func liveHistory(n int, d time.Duration) []market.Candle {
	awayFromEdge(d)
	end := time.Now().UTC().Truncate(d)
	out := make([]market.Candle, n)
	for i := range out {
		out[i] = market.Candle{Start: end.Add(-time.Duration(n-i) * d), Close: float64(1 + i)}
	}
	return out
}

// awayFromEdge waits until the current candle of length d has more than 5 s
// left. A test that reads the history and then ticks at the wall clock would
// otherwise straddle two candles: a gap before the first live candle.
func awayFromEdge(d time.Duration) {
	now := time.Now()
	if left := now.Truncate(d).Add(d).Sub(now); left < 5*time.Second {
		time.Sleep(left + 10*time.Millisecond)
	}
}

func smaRule(symbol, interval string, period int) string {
	return fmt.Sprintf(`{"name":"k","symbols":[%q],"condition":
		{"left":{"indicator":{"name":"sma","interval":%q,"time_period":%d}},"op":"gt","right":{"value":0}}}`,
		symbol, interval, period)
}

func (f *fakeHistory) askedFor() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.asked)
}

// waitSeries polls the loop until ok holds for the series (nil if there is
// none).
func (h *harness) waitSeries(sym, interval, want string, ok func(sr *series) bool) {
	h.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		var done bool
		h.inLoop(func(e *Engine, _ *batch) {
			var sr *series
			if s := e.symbols[sym]; s != nil {
				sr = s.series[interval]
			}
			done = ok(sr)
		})
		if done {
			return
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("%s %s: %s", sym, interval, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A live series keeps what its indicators need, and its warm-up asks for just
// that: sma(2) needs 2 closed candles.
func TestLiveSeriesKeepsWhatItsIndicatorsNeed(t *testing.T) {
	h := newHarness(t)
	h.hist.candles = map[string][]market.Candle{"BTC/USD 1min": liveHistory(100, time.Minute)}
	h.rule("u1", smaRule("BTC/USD", "1min", 2))
	h.waitSeries("BTC/USD", "1min", "want the 2 newest candles in an array of 2", func(sr *series) bool {
		return sr != nil && len(sr.closed) == 2 && cap(sr.closed) == 2 && sr.closed[1].close == 100
	})
	if asked := h.hist.askedFor(); !slices.Equal(asked, []string{"BTC/USD 1min 2"}) {
		t.Fatalf("warm-ups asked %q, want [BTC/USD 1min 2]", asked)
	}
	if got := h.savedCandles("BTC/USD", "1min"); len(got) != 2 || got[1].close != 100 {
		t.Fatalf("saved %+v, want the 2 newest candles", got)
	}
}

// A rule that needs more candles warms the series up again for them. When it
// goes, the series keeps only what the other rules need.
func TestSeriesFollowsTheLargestNeed(t *testing.T) {
	h := newHarness(t)
	h.hist.candles = map[string][]market.Candle{"BTC/USD 1min": liveHistory(100, time.Minute)}
	h.rule("u1", smaRule("BTC/USD", "1min", 2))
	h.waitSeries("BTC/USD", "1min", "want 2 candles", func(sr *series) bool { return sr != nil && len(sr.closed) == 2 })
	big := h.rule("u2", smaRule("BTC/USD", "1min", 50))
	h.waitSeries("BTC/USD", "1min", "want the 50 newest candles in an array of 50", func(sr *series) bool {
		return len(sr.closed) == 50 && cap(sr.closed) == 50 && sr.closed[49].close == 100
	})
	if asked := h.hist.askedFor(); !slices.Equal(asked, []string{"BTC/USD 1min 2", "BTC/USD 1min 50"}) {
		t.Fatalf("warm-ups asked %q", asked)
	}
	if err := h.rules.Delete(context.Background(), "u2", big.ID); err != nil {
		t.Fatal(err)
	}
	h.waitSeries("BTC/USD", "1min", "want 2 candles in an array of 2 and one indicator", func(sr *series) bool {
		return len(sr.closed) == 2 && cap(sr.closed) == 2 && len(sr.inds) == 1 && sr.closed[1].close == 100
	})
	if got := h.savedCandles("BTC/USD", "1min"); len(got) != 2 || got[0].close != 99 {
		t.Fatalf("saved %+v, want the 2 newest candles", got)
	}
	// It needs 30 now: the history was cut, so it is fetched again.
	h.rule("u2", smaRule("BTC/USD", "1min", 30))
	h.waitSeries("BTC/USD", "1min", "want 30 candles", func(sr *series) bool { return len(sr.closed) == 30 })
}

// Load sizes a series for all the rules that read it, not for the first
// one: sma(2) and sma(50) on one series keep 50 candles. The boot warm-up
// asks for 50, once.
func TestLoadKeepsTheLargestNeed(t *testing.T) {
	h := newHarness(t)
	h.hist.candles = map[string][]market.Candle{"BTC/USD 1min": liveHistory(100, time.Minute)}
	h.rule("u1", smaRule("BTC/USD", "1min", 2))
	h.rule("u2", smaRule("BTC/USD", "1min", 50))
	h.waitSeries("BTC/USD", "1min", "want 50 candles", func(sr *series) bool { return sr != nil && len(sr.closed) == 50 })
	h.shutdown()
	h.hist.mu.Lock()
	h.hist.asked, h.hist.err = nil, errors.New("offline") // the saved candles stay as they are
	h.hist.mu.Unlock()
	h.boot()
	h.inLoop(func(e *Engine, _ *batch) {
		if sr := e.symbols["BTC/USD"].series["1min"]; len(sr.closed) != 50 || sr.keep != 50 {
			t.Errorf("1min: %d candles, keeps %d; want 50 and 50", len(sr.closed), sr.keep)
		}
	})
	deadline := time.Now().Add(3 * time.Second)
	for len(h.hist.askedFor()) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if asked := h.hist.askedFor(); !slices.Equal(asked, []string{"BTC/USD 1min 50"}) {
		t.Fatalf("boot warm-ups asked %q, want [BTC/USD 1min 50]", asked)
	}
}

// A warm-up for fewer candles that lands after one for more is dropped: it
// would cut the history the series needs.
func TestOlderSmallerWarmUpIsIgnored(t *testing.T) {
	h := newHarness(t)
	h.hist.candles = map[string][]market.Candle{"BTC/USD 1min": liveHistory(100, time.Minute)}
	release := h.hist.hold("BTC/USD 1min 2")
	defer release()
	h.rule("u1", smaRule("BTC/USD", "1min", 2))
	h.rule("u2", smaRule("BTC/USD", "1min", 50))
	h.waitSeries("BTC/USD", "1min", "want 50 candles", func(sr *series) bool { return len(sr.closed) == 50 })
	release()
	deadline := time.Now().Add(3 * time.Second)
	for h.hist.callCount() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond) // the result reaches the loop
	h.waitSeries("BTC/USD", "1min", "want 50 candles still", func(sr *series) bool { return len(sr.closed) == 50 })
}

// A warm-up for more candles than the series keeps now (its rule went while
// it was on the way) is cut to what it keeps, and a later bigger need still
// fetches again.
func TestWarmUpAfterAShrinkIsCut(t *testing.T) {
	h := newHarness(t)
	h.hist.candles = map[string][]market.Candle{"BTC/USD 1min": liveHistory(100, time.Minute)}
	h.rule("u1", smaRule("BTC/USD", "1min", 2))
	h.waitSeries("BTC/USD", "1min", "want 2 candles", func(sr *series) bool { return sr != nil && len(sr.closed) == 2 })
	release := h.hist.hold("BTC/USD 1min 50")
	defer release()
	big := h.rule("u2", smaRule("BTC/USD", "1min", 50))
	if err := h.rules.Delete(context.Background(), "u2", big.ID); err != nil {
		t.Fatal(err)
	}
	h.sync()
	release()
	deadline := time.Now().Add(3 * time.Second)
	for h.hist.callCount() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond) // the result reaches the loop
	h.waitSeries("BTC/USD", "1min", "want 2 candles in an array of 2", func(sr *series) bool {
		return len(sr.closed) == 2 && cap(sr.closed) == 2
	})
	h.rule("u2", smaRule("BTC/USD", "1min", 30))
	h.waitSeries("BTC/USD", "1min", "want 30 candles", func(sr *series) bool { return len(sr.closed) == 30 })
}

// A warm-up still waiting for a credit when its series goes (its symbol
// stays) stops without paying, and does not bring the series back.
func TestWarmUpOfADroppedSeriesStopsUnpaid(t *testing.T) {
	h := newHarness(t)
	h.hist.candles = map[string][]market.Candle{
		"BTC/USD 1min": liveHistory(100, time.Minute),
		"BTC/USD 5min": liveHistory(100, 5*time.Minute),
	}
	h.rule("u1", smaRule("BTC/USD", "1min", 2))
	h.waitSeries("BTC/USD", "1min", "want 2 candles", func(sr *series) bool { return sr != nil && len(sr.closed) == 2 })
	release := h.hist.hold("BTC/USD 5min 2")
	defer release()
	five := h.rule("u2", smaRule("BTC/USD", "5min", 2))
	h.waitHist("the 5min warm-up never started", func(waiting, _ int) bool { return waiting == 1 })
	if err := h.rules.Delete(context.Background(), "u2", five.ID); err != nil {
		t.Fatal(err)
	}
	h.waitHist("the 5min warm-up goes on after its series went", func(_, stopped int) bool { return stopped == 1 })
	release()
	h.sync()
	if asked := h.hist.askedFor(); !slices.Equal(asked, []string{"BTC/USD 1min 2"}) {
		t.Fatalf("paid warm-ups %q, want only [BTC/USD 1min 2]", asked)
	}
	h.waitSeries("BTC/USD", "5min", "want no 5min series", func(sr *series) bool { return sr == nil })
	if got := h.savedCandles("BTC/USD", "5min"); len(got) != 0 {
		t.Fatalf("saved 5min candles %+v, want none", got)
	}
}

// The series of an EVAL: symbol stay when a rule on it goes: a rule added
// later still reads every tick sent so far.
func TestEvalSeriesStayWhenARuleGoes(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", sma2Cross10)
	five := h.rule("u2", smaRule("EVAL:A", "5min", 2))
	h.mustEval(minuteTicks("EVAL:A", 0, 100, func(i int) float64 { return float64(1 + i) })...)
	if err := h.rules.Delete(context.Background(), "u2", five.ID); err != nil {
		t.Fatal(err)
	}
	h.sync()
	h.inLoop(func(e *Engine, _ *batch) {
		sr := e.symbols["EVAL:A"].series["5min"]
		if sr == nil || len(sr.closed) != 19 || sr.keep != maxCandles || len(sr.inds) != 0 {
			t.Errorf("5min series = %+v, want 19 candles, keeping %d, with no indicator", sr, maxCandles)
		}
	})
}

// A history problem goes with its series: no rule reads it any more.
func TestDroppedSeriesForgetsItsProblem(t *testing.T) {
	h := newHarness(t)
	h.hist.err = &market.APIError{Code: 404, Message: "symbol not found"}
	h.rule("u1", smaRule("BTC/USD", "1min", 2))
	five := h.rule("u2", smaRule("BTC/USD", "5min", 2))
	h.waitProblems(five)
	if err := h.rules.Delete(context.Background(), "u2", five.ID); err != nil {
		t.Fatal(err)
	}
	h.sync()
	if ps := h.eng.Problems(five); len(ps) != 0 {
		t.Fatalf("problems of the dropped 5min series = %+v, want none", ps)
	}
}

// When the last indicator on an interval goes, the series and its saved
// candles go. A new rule on it warms it up again.
func TestUnusedSeriesIsDropped(t *testing.T) {
	h := newHarness(t)
	h.hist.candles = map[string][]market.Candle{
		"BTC/USD 1min": liveHistory(100, time.Minute),
		"BTC/USD 5min": liveHistory(100, 5*time.Minute),
	}
	h.rule("u1", smaRule("BTC/USD", "1min", 2))
	five := h.rule("u2", smaRule("BTC/USD", "5min", 2))
	h.waitSeries("BTC/USD", "5min", "want 2 candles", func(sr *series) bool { return sr != nil && len(sr.closed) == 2 })
	if err := h.rules.Delete(context.Background(), "u2", five.ID); err != nil {
		t.Fatal(err)
	}
	h.waitSeries("BTC/USD", "5min", "want no 5min series", func(sr *series) bool { return sr == nil })
	if got := h.savedCandles("BTC/USD", "5min"); len(got) != 0 {
		t.Fatalf("saved 5min candles %+v, want none", got)
	}
	h.rule("u2", smaRule("BTC/USD", "5min", 2))
	h.waitSeries("BTC/USD", "5min", "want 2 candles again", func(sr *series) bool { return sr != nil && len(sr.closed) == 2 })
	if asked := h.hist.askedFor(); len(slices.DeleteFunc(asked, func(a string) bool { return a != "BTC/USD 5min 2" })) != 2 {
		t.Fatalf("5min warm-ups = %q, want 2", h.hist.askedFor())
	}
}

// An EVAL: symbol keeps maxCandles in every interval, whatever its rules
// need: a rule added later reads all the ticks sent so far. A full series is
// an array of exactly maxCandles; a growing one has less than a block spare.
func TestEvalSeriesKeepMaxCandles(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", sma2Cross10)
	h.mustEval(minuteTicks("EVAL:A", 0, maxCandles+10, func(i int) float64 { return float64(1 + i) })...)
	h.inLoop(func(e *Engine, _ *batch) {
		s := e.symbols["EVAL:A"]
		if sr := s.series["1min"]; len(sr.closed) != maxCandles || cap(sr.closed) != maxCandles {
			t.Errorf("1min: %d candles in an array of %d, want %d in %d", len(sr.closed), cap(sr.closed), maxCandles, maxCandles)
		}
		five := (maxCandles + 9) / 5 // the last tick's bucket is open
		if sr := s.series["5min"]; len(sr.closed) != five || cap(sr.closed)-len(sr.closed) >= blockLen {
			t.Errorf("5min: %d candles in an array of %d, want %d with less than %d spare", len(sr.closed), cap(sr.closed), five, blockLen)
		}
	})
}

// After a restart every series is an array of exactly its saved candles.
func TestLoadedSeriesAreExact(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", sma2Cross10)
	h.mustEval(minuteTicks("EVAL:A", 0, 300, func(i int) float64 { return float64(1 + i) })...)
	h.restart()
	h.inLoop(func(e *Engine, _ *batch) {
		for interval, sr := range e.symbols["EVAL:A"].series {
			if cap(sr.closed) != len(sr.closed) {
				t.Errorf("%s: %d candles in an array of %d", interval, len(sr.closed), cap(sr.closed))
			}
		}
	})
}

// What a batch closed is not held after its commit: a big batch leaves no
// big array behind.
func TestAddedIsReleasedAfterACommit(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", sma2Cross10)
	h.mustEval(minuteTicks("EVAL:A", 0, 300, func(i int) float64 { return float64(1 + i) })...)
	h.inLoop(func(e *Engine, _ *batch) {
		for interval, sr := range e.symbols["EVAL:A"].series {
			if cap(sr.added) > blockLen {
				t.Errorf("%s: added holds an array of %d after the commit", interval, cap(sr.added))
			}
		}
	})
}

// Load keeps only what a series needs, and the older saved candles go.
func TestLoadCutsToWhatASeriesKeeps(t *testing.T) {
	h := newHarness(t)
	h.hist.err = errors.New("offline") // no warm-up: the saved candles stay as they are
	h.rule("u1", smaRule("BTC/USD", "1min", 2))
	h.shutdown()
	raw, err := sql.Open("sqlite", "file:"+h.path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Exec(`CREATE TABLE candles (symbol TEXT NOT NULL, interval TEXT NOT NULL, start INTEGER NOT NULL,
		close REAL NOT NULL, last INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (symbol, interval, start))`); err != nil {
		t.Fatal(err)
	}
	for i := range 100 {
		if _, err := raw.Exec(`INSERT INTO candles VALUES ('BTC/USD', '1min', ?, ?, 0)`,
			t0.Truncate(time.Minute).Add(time.Duration(i)*time.Minute).UnixNano(), 1+i); err != nil {
			t.Fatal(err)
		}
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}
	h.boot()
	h.inLoop(func(e *Engine, _ *batch) {
		if sr := e.symbols["BTC/USD"].series["1min"]; len(sr.closed) != 2 || cap(sr.closed) != 2 || sr.closed[1].close != 100 {
			t.Errorf("1min: %d candles in an array of %d, want the 2 newest", len(sr.closed), cap(sr.closed))
		}
	})
	if got := h.savedCandles("BTC/USD", "1min"); len(got) != 2 || got[0].close != 99 {
		t.Fatalf("saved %d candles, want the 2 newest", len(got))
	}
}
