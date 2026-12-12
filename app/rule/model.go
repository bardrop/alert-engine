// Package rule stores users' rules and tells the evaluators when the set
// changes.
package rule

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/bardrop/alert-engine/app/condition"
)

// Rule is a user's condition over a list of symbols.
type Rule struct {
	ID        string
	UserID    string
	Name      string
	Symbols   []string
	Condition json.RawMessage // as the user sent it
	Parsed    *condition.Condition
	Kind      condition.Kind
	CreatedAt time.Time
}

// Listener learns about rule changes. The stream engine and the daily worker
// each keep their own index of the rules they evaluate.
type Listener interface {
	RuleAdded(r Rule)
	RuleRemoved(r Rule)
}

// ErrNotFound means no such rule for this user.
var ErrNotFound = errors.New("rule not found")

// ValidationError is a bad request; its text says what to fix.
type ValidationError struct{ Reason string }

func (e *ValidationError) Error() string { return e.Reason }
