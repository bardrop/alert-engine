package engine

import (
	"strings"
	"time"

	"github.com/bardrop/alert-engine/app/condition"
	"github.com/bardrop/alert-engine/app/rule"
)

// symbol is the loop's state for one instrument.
type symbol struct {
	name   string
	eval   bool // an EVAL: symbol, fed only by POST /eval/ticks
	price  float64
	time   time.Time          // when the last price arrived
	minute time.Time          // the newest minute seen; a price for an older one is late
	ticked bool               // a tick has arrived (price and time are set)
	series map[string]*series // candles and indicators, by interval
	slots  []*slot            // the stream rules watching this symbol
	dirty  bool               // changed since the last commit

	seen    time.Time // wall time of its last tick, or of its last rule going: an EVAL: symbol with no rule is dropped after evalIdle
	dropped bool      // gone from the loop; its rows go at the commit
}

func newSymbol(name string) *symbol {
	return &symbol{name: name, eval: strings.HasPrefix(name, EvalPrefix), series: map[string]*series{}}
}

// ensureSeries returns the symbol's series for interval, creating it. An
// EVAL: series keeps maxCandles; a live one keeps 1 until its rules size it.
func (s *symbol) ensureSeries(interval string) *series {
	sr := s.series[interval]
	if sr == nil {
		d, _ := condition.IntervalDuration(interval)
		keep := 1
		if s.eval {
			keep = maxCandles
		}
		sr = &series{interval: interval, d: d, keep: keep, inds: map[string]*instance{}}
		s.series[interval] = sr
	}
	return sr
}

// slot is one rule evaluated on one symbol.
type slot struct {
	rule    *rule.Rule
	sym     *symbol
	st      condition.State
	dirty   bool
	removed bool // the rule was deleted; its state must not be written again
}

// symbolState is the saved form of a symbol.
type symbolState struct {
	Price  float64                `json:"price"`
	Time   int64                  `json:"time"`             // unix nanoseconds; 0 before the first tick
	Minute int64                  `json:"minute,omitempty"` // unix nanoseconds
	Open   map[string]savedCandle `json:"open,omitempty"`   // the candle being built, by interval
	// Warmed is how many candles the last landed warm-up asked for, by
	// interval: a series it filled short (the API had no more) is still full
	// after a restart, so its indicators keep giving values.
	Warmed map[string]int `json:"warmed,omitempty"`
	// Ready names the indicator instances that were ready, by interval: a
	// restart marks them ready again, and no others (see series.full). It is
	// always written, so state saved before it existed is told by its
	// absence.
	Ready map[string][]string `json:"ready"`
	// NoPrice marks an EVAL: symbol dropped once: Time and Minute only keep
	// its ticks in order, there is no price.
	NoPrice bool `json:"no_price,omitempty"`
}

type savedCandle struct {
	Start int64   `json:"s"` // unix nanoseconds
	Close float64 `json:"c"`
	Last  int64   `json:"l,omitempty"` // unix nanoseconds
}

// unixNano is how a time is saved; the zero time is 0.
func unixNano(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixNano()
}

// fromUnixNano reads a time saved by unixNano.
func fromUnixNano(n int64) time.Time {
	if n == 0 {
		return time.Time{}
	}
	return time.Unix(0, n).UTC()
}

type stateKey struct{ rule, symbol string }

// streamEnv is what a stream rule reads for one symbol.
type streamEnv struct{ s *symbol }

func (e streamEnv) Price() (float64, bool) { return e.s.price, e.s.ticked }

func (e streamEnv) Indicator(spec condition.IndicatorSpec) (float64, bool) {
	sr := e.s.series[spec.Interval]
	if sr == nil {
		return 0, false
	}
	in := sr.inds[instanceKey(spec)]
	if in == nil {
		return 0, false
	}
	// A live indicator waits for its full history. An EVAL: one is read as
	// soon as it is ready: its series has every tick since the first.
	if !e.s.eval && !sr.full(in) {
		return 0, false
	}
	return in.ind.Value(spec.Output)
}

// Field is never available on the stream: rules with fields are daily rules.
func (e streamEnv) Field(string) (float64, bool) { return 0, false }
