// Package engine evaluates stream rules on ticks.
//
// One goroutine (the loop) owns all stream state. Live ticks, eval ticks and
// rule changes reach it as events on one bounded channel, in order. It
// applies a batch of events, then commits the alerts and the changed state
// in one transaction, so a firing and the state that prevents its repeat are
// saved together or not at all.
package engine

import (
	"errors"
	"time"
)

// EvalPrefix marks symbols fed only by POST /eval/ticks. They run on tick
// time, never subscribe to the live feed and get no warm-up.
const EvalPrefix = "EVAL:"

// Tick is one price update.
type Tick struct {
	Symbol string
	Price  float64
	Time   time.Time
}

// Feed subscribes the live price stream to symbols. Subscribe must not block.
type Feed interface {
	Subscribe(symbols ...string)
}

// ValidationError is a rejected eval request; its text says what to fix.
type ValidationError struct{ Reason string }

func (e *ValidationError) Error() string { return e.Reason }

// ErrStopped means the loop is not running (shutting down or failed).
var ErrStopped = errors.New("engine stopped")
