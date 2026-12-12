package daily

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bardrop/alert-engine/app/market"
)

// An indicator the API refuses is shown on the rules that read it, not only
// logged. The symbol's other rules show nothing.
func TestRefusedIndicatorIsAProblem(t *testing.T) {
	h := newWorkerHarness(t, filepath.Join(t.TempDir(), "w.db"))
	h.src.Source = &failingSource{Source: h.src.Source, name: "willr", err: &market.APIError{Code: 400, Message: "invalid indicator"}}
	bad := h.create("bad", `{"left":{"indicator":{"name":"willr","interval":"1day"}},"op":"gt","right":{"value":0}}`)
	good := h.create("good", fmt.Sprintf(rsiAbove, 0))
	h.pass()
	ps := h.worker.Problems(bad)
	if len(ps) != 1 || ps[0].Symbol != "AAPL" ||
		!strings.Contains(ps[0].Reason, "willr(1day)") || !strings.Contains(ps[0].Reason, "invalid indicator") {
		t.Fatalf("problems = %+v, want one on AAPL that names willr(1day) and quotes the API", ps)
	}
	if ps := h.worker.Problems(good); len(ps) != 0 {
		t.Fatalf("the good rule shows %+v, want none", ps)
	}
}

// Fundamentals the API refuses for a symbol read as missing, so comparisons
// on them are false, as the spec says. The rule shows why.
func TestRefusedFundamentalsAreAProblem(t *testing.T) {
	h := newWorkerHarness(t, filepath.Join(t.TempDir(), "w.db"))
	h.src.Source = &failingSource{Source: h.src.Source, name: "earnings", err: &market.APIError{Code: 403, Message: "not available with your plan"}}
	r := h.create("d", fmt.Sprintf(rsiAbove, 0))
	h.pass()
	ps := h.worker.Problems(r)
	if len(ps) != 1 || !strings.Contains(ps[0].Reason, "earnings") || !strings.Contains(ps[0].Reason, "not available with your plan") {
		t.Fatalf("problems = %+v, want one that names earnings and quotes the API", ps)
	}
}

// Daily data that can't be fetched is shown on the symbol's daily rules, and
// goes away once a pass fetches it.
func TestDailyDataFailureIsAProblem(t *testing.T) {
	h := newWorkerHarness(t, filepath.Join(t.TempDir(), "w.db"))
	f := &failingSource{Source: h.src.Source, name: "rsi", err: &market.APIError{Code: 500, Message: "internal error"}}
	h.src.Source = f
	r := h.create("d", fmt.Sprintf(rsiAbove, 0))
	h.pass()
	if ps := h.worker.Problems(r); len(ps) != 1 || !strings.Contains(ps[0].Reason, "internal error") {
		t.Fatalf("problems = %+v, want one that quotes the API", ps)
	}
	f.err = nil
	h.pass()
	if ps := h.worker.Problems(r); len(ps) != 0 {
		t.Fatalf("problems = %+v, want none once the data is fetched", ps)
	}
}
