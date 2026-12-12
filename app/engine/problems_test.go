package engine

import (
	"strings"
	"testing"
	"time"

	"github.com/bardrop/alert-engine/app/market"
	"github.com/bardrop/alert-engine/app/rule"
)

// waitProblems returns the problems of r once there are some.
func (h *harness) waitProblems(r rule.Rule) []rule.Problem {
	h.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		if ps := h.eng.Problems(r); len(ps) > 0 {
			return ps
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("rule %s shows no problem", r.ID)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// A warm-up that gives up is shown on the rules that read the interval, not
// only logged: their indicators are not ready until enough live candles close.
func TestWarmUpThatGaveUpIsAProblem(t *testing.T) {
	h := newHarness(t)
	h.hist.err = &market.APIError{Code: 404, Message: "symbol not found"}
	r := h.rule("u1", smaOn("NOPE"))
	ps := h.waitProblems(r)
	if len(ps) != 1 || ps[0].Symbol != "NOPE" ||
		!strings.Contains(ps[0].Reason, "1min history") || !strings.Contains(ps[0].Reason, "symbol not found") {
		t.Fatalf("problems = %+v, want one on NOPE's 1min history that quotes the API", ps)
	}
	price := h.rule("u1", `{"name":"p","symbols":["NOPE"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`)
	if ps := h.eng.Problems(price); len(ps) != 0 {
		t.Fatalf("a price rule shows %+v: it reads no history", ps)
	}
}

// The price feed refusing a symbol is shown on its stream rules, and goes
// away when the feed takes the symbol.
func TestFeedRefusalIsAProblem(t *testing.T) {
	h := newHarness(t)
	r := h.rule("u1", `{"name":"p","symbols":["XYZ","ABC"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`)
	h.eng.FeedStatus("XYZ", "the price feed refused XYZ")
	if ps := h.eng.Problems(r); len(ps) != 1 || ps[0].Symbol != "XYZ" || ps[0].Reason != "the price feed refused XYZ" {
		t.Fatalf("problems = %+v, want the refusal of XYZ", ps)
	}
	h.eng.FeedStatus("XYZ", "")
	if ps := h.eng.Problems(r); len(ps) != 0 {
		t.Fatalf("problems = %+v, want none once the feed takes XYZ", ps)
	}
}
