package news

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/bardrop/alert-engine/app/market"
)

// A poll the API refuses is shown on the symbol's news rules, not only
// logged; a poll that works clears it. Other symbols show nothing.
func TestFailedPollIsAProblem(t *testing.T) {
	h := newHarness(t)
	r := h.create("NOPE", "MSFT")
	h.src.errs = map[string]error{"NOPE": &market.APIError{Code: 404, Message: "**symbol** not found"}}

	h.pass()
	ps := h.worker.Problems(r)
	if len(ps) != 1 || ps[0].Symbol != "NOPE" || !strings.Contains(ps[0].Reason, "**symbol** not found") {
		t.Fatalf("problems = %+v, want one on NOPE that quotes the API", ps)
	}
	h.src.errs = nil
	h.now = h.now.Add(rejectedWait)
	h.pass()
	if ps := h.worker.Problems(r); len(ps) != 0 {
		t.Fatalf("problems = %+v, want none after a poll that works", ps)
	}
}

// A poll reads at most maxPages pages. Releases past them are not read, and
// the rule says so instead of dropping them without a word.
func TestTooManyReleasesIsAProblem(t *testing.T) {
	h := newHarness(t)
	r := h.create("MSFT")
	for i := range pageSize * (maxPages + 1) {
		h.src.publish("MSFT", fmt.Sprintf("R%03d", i), r.CreatedAt.Add(time.Duration(i+1)*time.Second))
	}
	h.now = r.CreatedAt.Add(time.Hour)

	h.pass()
	ps := h.worker.Problems(r)
	if want := fmt.Sprint(pageSize * maxPages); len(ps) != 1 || !strings.Contains(ps[0].Reason, want) {
		t.Fatalf("problems = %+v, want one that names the cap of %s", ps, want)
	}
}
