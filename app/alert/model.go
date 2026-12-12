// Package alert stores firings and serves them to users.
package alert

import "time"

// Alert is one firing of a rule for one symbol.
type Alert struct {
	// ID is deterministic, so the same firing can never be stored twice:
	// <rule_id>:<symbol>:<fire_seq> on the stream, <rule_id>:<symbol>:<date>
	// for daily rules.
	ID          string
	UserID      string
	RuleID      string
	Symbol      string
	TriggeredAt time.Time // time of the tick or candle
	DetectedAt  time.Time // when the engine evaluated it
	Values      map[string]float64
}
