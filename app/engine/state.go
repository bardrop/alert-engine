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
	time   time.Time
	ticked bool    // a tick has arrived (price and time are set)
	slots  []*slot // the stream rules watching this symbol
	dirty  bool    // changed since the last commit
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
	Price float64 `json:"price"`
	Time  int64   `json:"time"` // unix nanoseconds
}

type stateKey struct{ rule, symbol string }

// streamEnv is what a stream rule reads for one symbol.
type streamEnv struct{ s *symbol }

func (e streamEnv) Price() (float64, bool) { return e.s.price, e.s.ticked }

func (e streamEnv) Indicator(condition.IndicatorSpec) (float64, bool) { return 0, false }

// Field is never available on the stream: rules with fields are daily rules.
func (e streamEnv) Field(string) (float64, bool) { return 0, false }
