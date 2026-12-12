package rule

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/bardrop/alert-engine/app/symbol"
)

// diagnoser is an evaluator that finds a problem on every AAPL rule named "bad".
type diagnoser struct{}

func (diagnoser) RuleAdded(Rule)   {}
func (diagnoser) RuleRemoved(Rule) {}
func (diagnoser) Problems(r Rule) []Problem {
	if r.Name != "bad" {
		return nil
	}
	return []Problem{{Symbol: "AAPL", Reason: "Twelve Data's price stream refused this symbol"}}
}

// GET /rules shows what keeps each rule from working, as its evaluators
// tell it, and [] when nothing does; so does the create answer.
func TestRulesShowTheirProblems(t *testing.T) {
	h, _ := newTestAPI(t, diagnoser{})
	const cond = `"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}`
	code, created := do(t, h, "POST", "/users/u1/rules", `{"name":"bad","symbols":["AAPL"],`+cond+`}`)
	if ps, ok := created["problems"].([]any); code != 201 || !ok || len(ps) != 1 {
		t.Fatalf("create = %d %v, want 201 with its one problem", code, created)
	}
	do(t, h, "POST", "/users/u1/rules", `{"name":"good","symbols":["MSFT"],`+cond+`}`)

	_, out := do(t, h, "GET", "/users/u1/rules", "")
	for _, x := range out["rules"].([]any) {
		r := x.(map[string]any)
		ps, ok := r["problems"].([]any)
		switch r["name"] {
		case "bad":
			p, _ := ps[0].(map[string]any)
			if len(ps) != 1 || p["symbol"] != "AAPL" || !strings.Contains(p["reason"].(string), "refused") {
				t.Errorf("bad rule problems = %v, want the refusal on AAPL", r["problems"])
			}
		case "good":
			if !ok || len(ps) != 0 {
				t.Errorf("good rule problems = %v, want []", r["problems"])
			}
		}
	}
}

type notLoaded struct{}

func (notLoaded) Check(string) error { return symbol.ErrNotLoaded }

// Before the first symbol list loads, a rule on a market symbol is a 503
// that says when to retry: never a 201, and never a bare 500.
func TestCreateBeforeTheSymbolListLoadsIs503(t *testing.T) {
	h, svc := newTestAPI(t)
	svc.CheckSymbols(notLoaded{}, "EVAL:")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("POST", "/users/u1/rules",
		strings.NewReader(`{"name":"n","symbols":["AAPL"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`)))
	if w.Code != http.StatusServiceUnavailable || w.Header().Get("Retry-After") != "30" || !strings.Contains(w.Body.String(), "still loading") {
		t.Fatalf("= %d Retry-After %q %s, want 503, 30 and why", w.Code, w.Header().Get("Retry-After"), w.Body)
	}
}
