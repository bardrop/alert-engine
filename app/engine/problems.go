package engine

import (
	"slices"

	"github.com/bardrop/alert-engine/app/condition"
	"github.com/bardrop/alert-engine/app/rule"
)

// The topics of the engine's problems: the price feed refused the symbol,
// or the warm-up of an interval gave up.
const feedTopic = "feed"

func historyTopic(interval string) string { return "history " + interval }

// FeedStatus records what the price feed said about symbol: why it refused
// the symbol, or "" when it took it.
func (e *Engine) FeedStatus(symbol, reason string) {
	if reason == "" {
		e.problems.Clear(symbol, feedTopic)
		return
	}
	e.problems.Set(symbol, feedTopic, reason)
}

// Problems tells what keeps the stream rule r from working on each of its
// symbols. It implements rule.Diagnoser.
func (e *Engine) Problems(r rule.Rule) []rule.Problem {
	if r.Kind != condition.Stream {
		return nil
	}
	topics := []string{feedTopic}
	for _, spec := range r.Parsed.Indicators {
		if t := historyTopic(spec.Interval); !slices.Contains(topics, t) {
			topics = append(topics, t)
		}
	}
	return e.problems.For(r.Symbols, topics)
}
