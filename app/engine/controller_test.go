package engine

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/bardrop/alert-engine/internal/web"
)

func TestEvalTicksEndpoint(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", gtZero)
	r := web.NewRouter(slog.New(slog.DiscardHandler))
	NewController(h.eng).Register(r.Group("/eval", web.BearerAuth("secret")))

	post := func(token, body string) (int, map[string]any) {
		req := httptest.NewRequest("POST", "/eval/ticks", bytes.NewBufferString(body))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		var out map[string]any
		_ = json.Unmarshal(w.Body.Bytes(), &out)
		return w.Code, out
	}

	ok := `{"ticks":[{"symbol":"EVAL:A","price":1.0849,"timestamp":"2026-12-12T15:00:00.120Z"},
		{"symbol":"EVAL:A","price":1.0852,"timestamp":"2026-12-12T15:00:00.480Z"}]}`
	if code, _ := post("", ok); code != 401 {
		t.Fatalf("no token: %d, want 401", code)
	}
	tests := []struct {
		body   string
		reason string
	}{
		{`{"ticks":`, "body is not valid JSON"},
		{`{}`, "ticks: missing"},
		{`{"ticks":[{"price":1,"timestamp":"2026-12-12T15:00:00Z"}]}`, "ticks[0].symbol: missing"},
		{`{"ticks":[{"symbol":"EVAL:A","timestamp":"2026-12-12T15:00:00Z"}]}`, "ticks[0].price: missing"},
		{`{"ticks":[{"symbol":"EVAL:A","price":1,"timestamp":"noon"}]}`, "ticks[0].timestamp"},
		{`{"ticks":[{"symbol":"EVAL:A","price":1}]}`, "ticks[0].timestamp: missing"},
	}
	for _, tt := range tests {
		code, out := post("secret", tt.body)
		if code != 400 || !strings.Contains(out["error"].(string), tt.reason) {
			t.Errorf("body %s: %d %v, want 400 with %q", tt.body, code, out, tt.reason)
		}
	}
	code, out := post("secret", ok)
	if code != 200 || out["accepted"] != float64(2) {
		t.Fatalf("valid ticks: %d %v, want 200 accepted 2", code, out)
	}
	if n := len(h.alertsOf("u1")); n != 1 {
		t.Fatalf("alerts right after 200 = %d, want 1", n)
	}
	code, out = post("secret", `{"ticks":[{"symbol":"EVAL:A","price":1,"timestamp":"2026-12-12T15:00:00.100Z"}]}`)
	if code != 400 || !strings.Contains(out["error"].(string), "ticks[0]: EVAL:A timestamp 2026-12-12T15:00:00.100Z is before the previous tick") {
		t.Fatalf("out of order: %d %v", code, out)
	}
}
