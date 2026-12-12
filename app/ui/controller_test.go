package ui

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/bardrop/alert-engine/internal/web"
)

func TestServesPageAndAPIDescription(t *testing.T) {
	r := web.NewRouter(slog.New(slog.DiscardHandler))
	NewController().Register(&r.RouterGroup)

	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	if w.Code != http.StatusOK || !strings.HasPrefix(w.Header().Get("Content-Type"), "text/html") {
		t.Fatalf("GET / = %d %q", w.Code, w.Header().Get("Content-Type"))
	}

	w = httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/openapi.json", nil))
	var doc struct {
		OpenAPI string         `json:"openapi"`
		Paths   map[string]any `json:"paths"`
	}
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &doc) != nil || doc.OpenAPI == "" {
		t.Fatalf("GET /openapi.json = %d, not an OpenAPI document", w.Code)
	}
	for _, p := range []string{"/users/{user_id}/rules", "/users/{user_id}/rules/{rule_id}", "/users/{user_id}/alerts",
		"/users/{user_id}/rules/{rule_id}/backtest", "/eval/ticks"} {
		if _, ok := doc.Paths[p]; !ok {
			t.Errorf("openapi.json has no path %s", p)
		}
	}
}
