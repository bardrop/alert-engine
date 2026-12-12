package news

import (
	"fmt"
	"time"

	"github.com/bardrop/alert-engine/app/condition"
	"github.com/bardrop/alert-engine/app/rule"
)

// newsTopic is the topic of a symbol's news problem: its last poll failed,
// or found more releases than one poll reads.
const newsTopic = "news"

// pollReason says why a poll failed and when the symbol is asked again.
func pollReason(err error) string {
	return fmt.Sprintf("press releases could not be fetched: %v; asked again in %g min", err, wait(err).Minutes())
}

// cappedReason says that a poll since since read only the newest releases.
func cappedReason(since time.Time) string {
	return fmt.Sprintf("more than %d press releases came out since %s, more than one poll reads; older ones may be missed",
		pageSize*maxPages, since.UTC().Format(time.RFC3339))
}

// Problems tells what keeps the news rule r from working on each of its
// symbols. It implements rule.Diagnoser.
func (w *Worker) Problems(r rule.Rule) []rule.Problem {
	if r.Kind != condition.News {
		return nil
	}
	return w.problems.For(r.Symbols, []string{newsTopic})
}
