// Package alert stores firings and serves them to users.
package alert

import "time"

// Alert is one firing of a rule for one symbol.
type Alert struct {
	// ID is deterministic, so the same firing can never be stored twice:
	// <rule_id>:<symbol>:<fire_seq> on the stream, <rule_id>:<symbol>:<date>
	// for daily rules, <rule_id>:<symbol>:news:<release id> for news rules.
	ID          string
	UserID      string
	RuleID      string
	Symbol      string
	TriggeredAt time.Time // time of the tick, candle or press release
	DetectedAt  time.Time // when the engine evaluated it
	// Values are the operand values at the firing (numbers), or the press
	// release's title and id for a news rule.
	Values map[string]any
}

// Numbers turns operand values into alert values.
func Numbers(values map[string]float64) map[string]any {
	out := make(map[string]any, len(values))
	for k, v := range values {
		out[k] = v
	}
	return out
}
