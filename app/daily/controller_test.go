package daily

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bardrop/alert-engine/app/rule"
	"github.com/bardrop/alert-engine/internal/db"
	"github.com/bardrop/alert-engine/internal/web"
)

func TestBacktestEndpoint(t *testing.T) {
	conn, err := db.Open(filepath.Join(t.TempDir(), "t.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	rules := rule.NewService(rule.NewRepository(conn))
	r := web.NewRouter(slog.New(slog.DiscardHandler))
	NewController(rules, NewService(loadFixture(t))).Register(&r.RouterGroup)

	create := func(body string) string {
		x, err := rules.Create(context.Background(), "u1", []byte(body))
		if err != nil {
			t.Fatal(err)
		}
		return x.ID
	}
	get := func(path string) (int, map[string]any) {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		var out map[string]any
		_ = json.Unmarshal(w.Body.Bytes(), &out)
		return w.Code, out
	}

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
