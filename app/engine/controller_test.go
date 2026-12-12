package engine

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/bardrop/alert-engine/internal/web"
)

func TestEvalTicksEndpoint(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", gtZero)
	r := web.NewRouter(slog.New(slog.DiscardHandler))
	NewController(h.eng).Register(r.Group("/eval"))

	post := func(body string) (int, map[string]any) {
		return postTo(r, "/eval/ticks", body)
	}
	if code, out := postTo(r, "/eval/ticks?dry_run=1", `{"ticks":[]}`); code != 400 || out["error"] != `unknown query parameter "dry_run"; this endpoint takes none` {
		t.Errorf("a query parameter: %d %v, want 400 naming it", code, out)
	}

	ok := `{"ticks":[{"symbol":"EVAL:A","price":1.0849,"timestamp":"2026-12-12T15:00:00.120Z"},
		{"symbol":"EVAL:A","price":1.0852,"timestamp":"2026-12-12T15:00:00.480Z"}]}`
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
		{`{"ticks":[{"symbol":"EVAL:A","price":1,"price":2,"timestamp":"2026-12-12T15:00:00Z"}]}`, `ticks[0]: key "price" is listed twice; send each key once`},
		{`{"ticks":[],"ticks":[{"symbol":"EVAL:A","price":1,"timestamp":"2026-12-12T15:00:00Z"}]}`, `body: key "ticks" is listed twice; send each key once`},
	}
	for _, tt := range tests {
		code, out := post(tt.body)
		if code != 400 || !strings.Contains(out["error"].(string), tt.reason) {
			t.Errorf("body %s: %d %v, want 400 with %q", tt.body, code, out, tt.reason)
		}
	}
	code, out := post(ok)
	if code != 200 || out["accepted"] != float64(2) {
		t.Fatalf("valid ticks: %d %v, want 200 accepted 2", code, out)
	}
	if n := len(h.alertsOf("u1")); n != 1 {
		t.Fatalf("alerts right after 200 = %d, want 1", n)
	}
	code, out = post(`{"ticks":[{"symbol":"EVAL:A","price":1,"timestamp":"2026-12-12T15:00:00.100Z"}]}`)
	if code != 400 || !strings.Contains(out["error"].(string), "ticks[0]: EVAL:A timestamp 2026-12-12T15:00:00.100Z is before the previous tick") {
		t.Fatalf("out of order: %d %v", code, out)
	}
}

func postTo(h http.Handler, path, body string) (int, map[string]any) {
	req := httptest.NewRequest("POST", path, bytes.NewBufferString(body))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	var out map[string]any
	_ = json.Unmarshal(w.Body.Bytes(), &out)
	return w.Code, out
}

// A field the endpoint does not read used to be dropped without a word, so
// a tick with "ts" instead of "timestamp" said the timestamp was missing.
// Each 400 names the field and the fields allowed there, and applies nothing.
func TestEvalTicksRejectsUnknownFields(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", gtZero)
	r := web.NewRouter(slog.New(slog.DiscardHandler))
	NewController(h.eng).Register(r.Group("/eval"))

	tests := []struct{ body, want string }{
		{`{"ticks":[{"symbol":"EVAL:A","price":1,"timestamp":"2026-12-12T15:00:00Z","volume":5}]}`,
			`ticks[0]: unknown field "volume"; a tick takes only symbol, price and timestamp`},
		{`{"ticks":[{"symbol":"EVAL:A","price":1,"timestamp":"2026-12-12T15:00:00Z"},{"symbol":"EVAL:A","price":1,"ts":"2026-12-12T15:00:01Z"}]}`,
			`ticks[1]: unknown field "ts"; a tick takes only symbol, price and timestamp`},
		{`{"ticks":[{"Symbol":"EVAL:A","price":1,"timestamp":"2026-12-12T15:00:00Z"}]}`,
			`ticks[0]: unknown field "Symbol"; a tick takes only symbol, price and timestamp`},
		{`{"ticks":[{"symbol":"EVAL:A","price":1,"timestamp":"2026-12-12T15:00:00Z"}],"source":"replay"}`,
			`body: unknown field "source"; the body takes only ticks, for example ` + tickExample},
		{`[]`, `body: must be an object; send ` + tickExample},
		{`{"ticks":{}}`, `ticks: must be a list; send ` + tickExample},
		{`{"ticks":[1]}`, `ticks[0]: must be an object; for example {"symbol": "EVAL:A", "price": 1.0849, "timestamp": "2026-12-12T15:00:00.120Z"}`},
		{`{"ticks":[null]}`, `ticks[0]: must be an object; for example {"symbol": "EVAL:A", "price": 1.0849, "timestamp": "2026-12-12T15:00:00.120Z"}`},
		{`{"ticks":[{"symbol":7,"price":1,"timestamp":"2026-12-12T15:00:00Z"}]}`, `ticks[0].symbol: must be a string; for example "EVAL:A"`},
		{`{"ticks":[{"symbol":"EVAL:A","price":"1.5","timestamp":"2026-12-12T15:00:00Z"}]}`, `ticks[0].price: must be a number; for example 1.0849`},
	}
	for _, tt := range tests {
		if code, out := postTo(r, "/eval/ticks", tt.body); code != 400 || out["error"] != tt.want {
			t.Errorf("body %s:\n got %d %q\nwant 400 %q", tt.body, code, out["error"], tt.want)
		}
	}
	if n := len(h.alertsOf("u1")); n != 0 {
		t.Fatalf("alerts after the 400s = %d, want 0: a 400 applies nothing", n)
	}
}

// A market price is above 0. A tick at 0 or below is a 400 that names it,
// and the request applies nothing, not even the good tick before it.
func TestEvalTicksRejectsPricesNotAboveZero(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", gtZero)
	r := web.NewRouter(slog.New(slog.DiscardHandler))
	NewController(h.eng).Register(r.Group("/eval"))

	want := "ticks[1].price: must be greater than 0; for example 1.0849"
	for _, price := range []string{"0", "-0", "-1.5"} {
		body := `{"ticks":[{"symbol":"EVAL:A","price":1,"timestamp":"2026-12-12T15:00:00Z"},
			{"symbol":"EVAL:A","price":` + price + `,"timestamp":"2026-12-12T15:00:01Z"}]}`
		if code, out := postTo(r, "/eval/ticks", body); code != 400 || out["error"] != want {
			t.Errorf("price %s:\n got %d %q\nwant 400 %q", price, code, out["error"], want)
		}
	}
	if n := len(h.alertsOf("u1")); n != 0 {
		t.Fatalf("alerts after the 400s = %d, want 0: a 400 applies nothing", n)
	}
}
