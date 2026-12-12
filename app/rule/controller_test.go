package rule

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/bardrop/alert-engine/internal/db"
	"github.com/bardrop/alert-engine/internal/web"
)

func newTestAPI(t *testing.T, listeners ...Listener) (*gin.Engine, *Service) {
	t.Helper()
	conn, err := db.Open(filepath.Join(t.TempDir(), "t.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	svc := NewService(NewRepository(conn), listeners...)
	r := web.NewRouter(slog.New(slog.DiscardHandler))
	NewController(svc).Register(&r.RouterGroup)
	return r, svc
}

func do(t *testing.T, h http.Handler, method, path, body string) (int, map[string]any) {
	t.Helper()
	req := httptest.NewRequest(method, path, bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	var out map[string]any
	if w.Body.Len() > 0 {
		if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
			t.Fatalf("%s %s: body is not JSON: %q", method, path, w.Body.String())
		}
	}
	return w.Code, out
}

// The bodies of evals/public_cases.json V01-V08.
func TestCreateValidation(t *testing.T) {
	tests := []struct {
		id   string
		body string
		want int
	}{
		{"V01", `{"name":"bad interval","symbols":["EUR/USD"],"condition":{"left":{"indicator":{"name":"rsi","interval":"13min","time_period":14}},"op":"lt","right":{"value":30}}}`, 400},
		{"V02", `{"name":"bad op","symbols":["EUR/USD"],"condition":{"left":{"price":{}},"op":"between","right":{"value":1}}}`, 400},
		{"V03", `{"name":"bad operand","symbols":["EUR/USD"],"condition":{"left":{"vibes":{}},"op":"gt","right":{"value":1}}}`, 400},
		{"V04", `{"name":"no right","symbols":["EUR/USD"],"condition":{"left":{"price":{}},"op":"gt"}}`, 400},
		{"V05", `{"name":"no symbols","symbols":[],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`, 400},
		{"V06", `{"name": `, 400},
		{"V07", `{"name":"ok daily","symbols":["AAPL"],"condition":{"left":{"indicator":{"name":"rsi","interval":"1day","time_period":14}},"op":"lt","right":{"value":30}}}`, 201},
		{"V08", `{"name":"ok stream","symbols":["EUR/USD"],"condition":{"left":{"price":{}},"op":"crosses_above","right":{"value":1.085}}}`, 201},
		{"duplicate symbol", `{"name":"dup","symbols":["AAPL","AAPL"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`, 400},
		{"blank symbol", `{"name":"blank","symbols":[" "],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`, 400},
		{"no name", `{"symbols":["AAPL"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`, 400},
		{"no condition", `{"name":"x","symbols":["AAPL"]}`, 400},
	}
	h, _ := newTestAPI(t)
	for _, tt := range tests {
		t.Run(tt.id, func(t *testing.T) {
			code, out := do(t, h, "POST", "/users/u1/rules", tt.body)
			if code != tt.want {
				t.Fatalf("status = %d, want %d (body %v)", code, tt.want, out)
			}
			if tt.want == 400 && out["error"] == "" {
				t.Fatalf("400 without a reason: %v", out)
			}
			if tt.want == 201 && out["rule_id"] == "" {
				t.Fatalf("201 without rule_id: %v", out)
			}
		})
	}
}

func TestCRUD(t *testing.T) {
	h, _ := newTestAPI(t)
	body := `{"name":"c","symbols":["EUR/USD"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`

	// C01
	code, out := do(t, h, "POST", "/users/u1/rules", body)
	id, _ := out["rule_id"].(string)
	if code != 201 || id == "" {
		t.Fatalf("C01: create = %d %v", code, out)
	}
	// C02
	if ids := listIDs(t, h, "u1"); len(ids) != 1 || ids[0] != id {
		t.Fatalf("C02: list = %v, want [%s]", ids, id)
	}
	// C05: another user sees nothing, and cannot delete it.
	if ids := listIDs(t, h, "u2"); len(ids) != 0 {
		t.Fatalf("C05: other user sees %v", ids)
	}
	if code, _ := do(t, h, "DELETE", "/users/u2/rules/"+id, ""); code != 404 {
		t.Fatalf("delete by another user = %d, want 404", code)
	}
	// C03
	if code, _ := do(t, h, "DELETE", "/users/u1/rules/"+id, ""); code != 204 {
		t.Fatalf("C03: delete = %d, want 204", code)
	}
	// C04
	if ids := listIDs(t, h, "u1"); len(ids) != 0 {
		t.Fatalf("C04: list after delete = %v", ids)
	}
	if code, out := do(t, h, "DELETE", "/users/u1/rules/"+id, ""); code != 404 || out["error"] == "" {
		t.Fatalf("delete unknown = %d %v, want 404 with a reason", code, out)
	}
}

func TestListShape(t *testing.T) {
	h, _ := newTestAPI(t)
	do(t, h, "POST", "/users/u1/rules", `{"name":"n","symbols":["AAPL","MSFT"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`)
	code, out := do(t, h, "GET", "/users/u1/rules", "")
	if code != 200 {
		t.Fatalf("list = %d", code)
	}
	rules := out["rules"].([]any)
	r := rules[0].(map[string]any)
	if r["name"] != "n" || len(r["symbols"].([]any)) != 2 || r["condition"] == nil || r["kind"] != "stream" {
		t.Fatalf("rule = %v", r)
	}
}

func listIDs(t *testing.T, h http.Handler, user string) []string {
	t.Helper()
	code, out := do(t, h, "GET", "/users/"+user+"/rules", "")
	if code != 200 {
		t.Fatalf("list %s = %d", user, code)
	}
	var ids []string
	for _, r := range out["rules"].([]any) {
		ids = append(ids, r.(map[string]any)["rule_id"].(string))
	}
	return ids
}

// The rules routes take no query parameters: one sent is a 400, and the
// request does nothing.
func TestRulesRejectQueryParameters(t *testing.T) {
	h, _ := newTestAPI(t)
	body := `{"name":"q","symbols":["AAPL"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`
	_, out := do(t, h, "POST", "/users/u1/rules", body)
	id, _ := out["rule_id"].(string)

	for _, tt := range []struct{ method, path, body string }{
		{"POST", "/users/u1/rules?dry_run=1", body},
		{"GET", "/users/u1/rules?kind=daily", ""},
		{"DELETE", "/users/u1/rules/" + id + "?force=1", ""},
	} {
		code, out := do(t, h, tt.method, tt.path, tt.body)
		if code != 400 || !strings.Contains(out["error"].(string), "; this endpoint takes none") {
			t.Errorf("%s %s = %d %v, want 400 naming the parameter", tt.method, tt.path, code, out)
		}
	}
	if ids := listIDs(t, h, "u1"); len(ids) != 1 || ids[0] != id {
		t.Fatalf("rules after the 400s = %v, want only %s", ids, id)
	}
}

// encoding/json keeps the last of a repeated key without a word: the rule
// would not be the one sent.
func TestCreateRejectsRepeatedKeys(t *testing.T) {
	h, _ := newTestAPI(t)
	tests := []struct{ body, want string }{
		{`{"name":"a","symbols":["AAPL"],"condition":{"all":[{"left":{"price":{}},"op":"gt","right":{"value":1}},{"left":{"price":{}},"op":"gt","op":"lt","right":{"value":2}}]}}`,
			`condition.all[1]: key "op" is listed twice; send each key once`},
		{`{"name":"a","symbols":["AAPL"],"name":"b","condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`,
			`body: key "name" is listed twice; send each key once`},
	}
	for _, tt := range tests {
		if code, out := do(t, h, "POST", "/users/u1/rules", tt.body); code != 400 || out["error"] != tt.want {
			t.Errorf("POST %s = %d %v, want 400 %q", tt.body, code, out, tt.want)
		}
	}
	if ids := listIDs(t, h, "u1"); len(ids) != 0 {
		t.Fatalf("rules after the 400s = %v, want none", ids)
	}
}
