package daily

import (
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/bardrop/alert-engine/app/condition"
	"github.com/bardrop/alert-engine/app/rule"
)

// The topics of the daily problems: the symbol's daily data could not be
// fetched, Twelve Data refused an indicator, or it has no data of a
// fundamentals endpoint for the symbol.
const dataTopic = "data"

func indicatorTopic(spec condition.IndicatorSpec) string { return "indicator " + spec.Key() }

func fundamentalsTopic(endpoint string) string { return "fundamentals " + endpoint }

// dataReason says why a symbol's daily data is missing and when it is asked
// for again, wait after now.
func dataReason(err error, wait time.Duration) string {
	if wait > 0 {
		return fmt.Sprintf("no daily data: Twelve Data refused it (%v); asked again in %g hours", err, wait.Hours())
	}
	return fmt.Sprintf("no daily data: the fetch failed (%v); asked again within %g minutes", err, passEvery.Minutes())
}

// Problems tells what keeps the daily rule r from working on each of its
// symbols. It implements rule.Diagnoser.
func (w *Worker) Problems(r rule.Rule) []rule.Problem {
	if r.Kind != condition.Daily {
		return nil
	}
	topics := []string{dataTopic}
	for _, spec := range r.Parsed.Indicators {
		if t := indicatorTopic(spec); !slices.Contains(topics, t) {
			topics = append(topics, t)
		}
	}
	for _, endpoint := range slices.Sorted(maps.Keys(byEndpoint(r.Parsed.Fields))) {
		topics = append(topics, fundamentalsTopic(endpoint))
	}
	return w.problems.For(r.Symbols, topics)
}
