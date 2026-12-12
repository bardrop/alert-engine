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
	Time   time.Time // when the price arrived: the triggered_at of its alerts
	// Minute is the minute the price belongs to (the WebSocket timestamp):
	// it picks the candle. Zero means Time, as an eval tick has one time.
	Minute time.Time
}

// goodPrice is true for a price a market can quote: above 0. A tick at 0 or
// below is a 400 at /eval/ticks and is dropped from the live feed.
func goodPrice(p float64) bool { return p > 0 }

// minute is the time that picks the tick's candle.
func (t Tick) minute() time.Time {
	if t.Minute.IsZero() {
		return t.Time
	}
	return t.Minute
}

// Feed subscribes the live price stream to symbols, and drops symbols no
// rule uses any more. Neither may block.
type Feed interface {
	Subscribe(symbols ...string)
	Unsubscribe(symbols ...string)
}

// ValidationError is a rejected eval request; its text says what to fix.
type ValidationError struct{ Reason string }

func (e *ValidationError) Error() string { return e.Reason }

// ErrStopped means the loop is not running (shutting down or failed).
var ErrStopped = errors.New("engine stopped")
