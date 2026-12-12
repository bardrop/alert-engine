package daily

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bardrop/alert-engine/app/market"
	"github.com/bardrop/alert-engine/app/rule"
	"github.com/bardrop/alert-engine/internal/db"
	"github.com/bardrop/alert-engine/internal/web"
)

// backtestAPI serves the backtest endpoint over src. create stores a rule
// for user u1 and returns its ID; get calls a path.
func backtestAPI(t *testing.T, src Source) (create func(body string) string, get func(path string) (int, map[string]any)) {
	t.Helper()
	conn, err := db.Open(filepath.Join(t.TempDir(), "t.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	rules := rule.NewService(rule.NewRepository(conn))
	r := web.NewRouter(slog.New(slog.DiscardHandler))
	NewController(rules, NewService(src)).Register(&r.RouterGroup)

	create = func(body string) string {
		x, err := rules.Create(context.Background(), "u1", []byte(body))
		if err != nil {
			t.Fatal(err)
		}
		return x.ID
	}
	get = func(path string) (int, map[string]any) {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		var out map[string]any
		_ = json.Unmarshal(w.Body.Bytes(), &out)
		return w.Code, out
	}
	return create, get
}

func TestBacktestEndpoint(t *testing.T) {
	create, get := backtestAPI(t, loadFixture(t))

	d01 := create(`{"name":"D01","symbols":["AAPL"],"condition":{"left":{"price":{}},"op":"crosses_above","right":{"value":355}}}`)
	code, out := get("/users/u1/rules/" + d01 + "/backtest?days=30")
	if code != 200 {
		t.Fatalf("backtest = %d %v", code, out)
	}
	alerts := out["alerts"].([]any)
	first := alerts[0].(map[string]any)
	if len(alerts) != 3 || first["symbol"] != "AAPL" || first["triggered_at"] != "2026-11-11" || first["values"] == nil {
		t.Fatalf("alerts = %v", alerts)
	}

	if code, _ := get("/users/u1/rules/" + d01 + "/backtest"); code != 200 {
		t.Fatalf("no days (default 30) = %d", code)
	}
	for _, days := range []string{"0", "abc", "100000"} {
		if code, out := get("/users/u1/rules/" + d01 + "/backtest?days=" + days); code != 400 || out["error"] == nil {
			t.Fatalf("days=%s: %d %v, want 400 with a reason", days, code, out)
		}
	}
	if code, _ := get("/users/u2/rules/" + d01 + "/backtest"); code != 404 {
		t.Fatalf("other user's rule = %d, want 404", code)
	}
	intraday := create(`{"name":"i","symbols":["AAPL"],"condition":{"left":{"indicator":{"name":"rsi","interval":"5min"}},"op":"lt","right":{"value":30}}}`)
	if code, out := get("/users/u1/rules/" + intraday + "/backtest"); code != 400 || !strings.Contains(out["error"].(string), "intraday") {
		t.Fatalf("intraday rule = %d %v, want 400", code, out)
	}
	unknown := create(`{"name":"u","symbols":["NOPE"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`)
	if code, out := get("/users/u1/rules/" + unknown + "/backtest"); code != 400 || !strings.Contains(out["error"].(string), "NOPE") {
		t.Fatalf("unknown symbol = %d %v, want 400 naming the symbol", code, out)
	}
}

// The API refusing a request (a 4xx but 429, such as a symbol not in the
// plan) is about the rule, so it is a 400 with the reason, not a 502.
func TestBacktestRefusalIs400(t *testing.T) {
	plan := &market.APIError{Code: 403, Message: "willr is not available with your plan"}
	create, get := backtestAPI(t, &failingSource{Source: loadFixture(t), name: "willr", err: plan})
	refused := create(`{"name":"v","symbols":["AAPL"],"condition":{"left":{"indicator":{"name":"willr","interval":"1day"}},"op":"gt","right":{"value":0}}}`)
	if code, out := get("/users/u1/rules/" + refused + "/backtest"); code != 400 || !strings.Contains(out["error"].(string), "not available") {
		t.Fatalf("refused = %d %v, want 400 with the API's reason", code, out)
	}
}

// Fundamentals the API has not got for a symbol read as missing, so the
// backtest finds fewer days; its "problems" say why, instead of nothing.
func TestBacktestShowsRefusedFundamentals(t *testing.T) {
	plan := &market.APIError{Code: 404, Message: "earnings not found for this symbol"}
	create, get := backtestAPI(t, &failingSource{Source: loadFixture(t), name: "earnings", err: plan})
	id := create(`{"name":"e","symbols":["AAPL"],"condition":{"left":{"field":"earnings.earnings.0.surprise_prc"},"op":"gt","right":{"value":0}}}`)
	code, out := get("/users/u1/rules/" + id + "/backtest")
	if code != 200 {
		t.Fatalf("backtest = %d %v, want 200", code, out)
	}
	ps, _ := out["problems"].([]any)
	if len(ps) != 1 {
		t.Fatalf("problems = %v, want one", out["problems"])
	}
	p := ps[0].(map[string]any)
	if reason, _ := p["reason"].(string); p["symbol"] != "AAPL" ||
		!strings.Contains(reason, "earnings") || !strings.Contains(reason, "not found for this symbol") {
		t.Fatalf("problem = %v, want AAPL, naming earnings and quoting the API", p)
	}

	price := create(`{"name":"p","symbols":["AAPL"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`)
	code, out = get("/users/u1/rules/" + price + "/backtest")
	if ps, ok := out["problems"].([]any); code != 200 || !ok || len(ps) != 0 {
		t.Fatalf("clean backtest = %d problems %v, want 200 and an empty list", code, out["problems"])
	}
}

func TestBacktestQueryParameters(t *testing.T) {
	create, get := backtestAPI(t, loadFixture(t))
	id := create(`{"name":"q","symbols":["AAPL"],"condition":{"left":{"price":{}},"op":"crosses_above","right":{"value":355}}}`)
	for _, tt := range []struct{ query, err string }{
		{"day=5", `unknown query parameter "day"; this endpoint takes days`},
		{"days=5&days=10", `query parameter "days" is repeated; send it once`},
	} {
		if code, out := get("/users/u1/rules/" + id + "/backtest?" + tt.query); code != 400 || out["error"] != tt.err {
			t.Errorf("?%s = %d %v, want 400 %q", tt.query, code, out, tt.err)
		}
	}
}
