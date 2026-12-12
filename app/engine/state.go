package engine

import (
	"time"

	"github.com/bardrop/alert-engine/app/condition"
	"github.com/bardrop/alert-engine/app/rule"
)

// symbol is the loop's state for one instrument.
type symbol struct {
	name   string
	price  float64
	time   time.Time          // when the last price arrived
	minute time.Time          // the newest minute seen; a price for an older one is late
	ticked bool               // a tick has arrived (price and time are set)
	series map[string]*series // candles and indicators, by interval
	slots  []*slot            // the stream rules watching this symbol
	dirty  bool               // changed since the last commit
}

func newSymbol(name string) *symbol {
	return &symbol{name: name, series: map[string]*series{}}
}

// ensureSeries returns the symbol's series for interval, creating it.
func (s *symbol) ensureSeries(interval string) *series {
	sr := s.series[interval]
	if sr == nil {
		d, _ := condition.IntervalDuration(interval)
		sr = &series{interval: interval, d: d, inds: map[string]*instance{}}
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
	return in.ind.Value(spec.Output)
}

// Field is never available on the stream: rules with fields are daily rules.
func (e streamEnv) Field(string) (float64, bool) { return 0, false }
