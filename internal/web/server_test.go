package web

import (
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func newTestRouter() *gin.Engine {
	return NewRouter(slog.New(slog.DiscardHandler))
}

func serve(r http.Handler, method, path, auth string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, nil)
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

func TestHealthz(t *testing.T) {
	w := serve(newTestRouter(), http.MethodGet, "/healthz", "")
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"status":"ok"`) {
		t.Fatalf("GET /healthz = %d %s, want 200 with status ok", w.Code, w.Body.String())
	}
}

func TestRecoverReturnsJSON500(t *testing.T) {
	r := newTestRouter()
	r.GET("/boom", func(*gin.Context) { panic("boom") })
	w := serve(r, http.MethodGet, "/boom", "")
	if w.Code != http.StatusInternalServerError || !strings.Contains(w.Body.String(), `"error":`) {
		t.Fatalf("panic = %d %s, want 500 JSON error", w.Code, w.Body.String())
	}
}

func TestUnknownRouteJSON404(t *testing.T) {
	w := serve(newTestRouter(), http.MethodGet, "/nope", "")
	if w.Code != http.StatusNotFound || !strings.Contains(w.Body.String(), `"error":`) {
		t.Fatalf("unknown route = %d %s, want 404 JSON error", w.Code, w.Body.String())
	}
}

func TestFormatTime(t *testing.T) {
	ts := time.Date(2026, 12, 12, 19, 0, 0, 480_000_000, time.FixedZone("Dubai", 4*3600))
	if got, want := FormatTime(ts), "2026-12-12T15:00:00.480Z"; got != want {
		t.Fatalf("FormatTime = %q, want %q", got, want)
	}
}

func TestInternalHidesAndLogsError(t *testing.T) {
	var logs strings.Builder
	r := NewRouter(slog.New(slog.NewTextHandler(&logs, nil)))
	r.GET("/fail", func(c *gin.Context) { Internal(c, errors.New("disk on fire")) })
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest("GET", "/fail", nil))
	if w.Code != 500 || strings.Contains(w.Body.String(), "disk") || !strings.Contains(w.Body.String(), `"error":`) {
		t.Fatalf("got %d %s", w.Code, w.Body)
	}
	if !strings.Contains(logs.String(), "disk on fire") {
		t.Fatalf("error not logged: %s", logs.String())
	}
}

// A body on GET or DELETE would be ignored without a word, so it is a 400.
func TestBodyOnGetOrDeleteIs400(t *testing.T) {
	r := NewRouter(slog.New(slog.DiscardHandler))
	for _, m := range []string{"GET", "DELETE", "POST"} {
		r.Handle(m, "/x", func(c *gin.Context) { c.Status(http.StatusNoContent) })
	}
	for _, tt := range []struct {
		method, body string
		want         int
	}{
		{"GET", `{"since":"2026-12-01"}`, 400},
		{"DELETE", `{"rule_id":"r1"}`, 400},
		{"GET", "", 204},
		{"DELETE", "", 204},
		{"POST", `{}`, 204},
	} {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(tt.method, "/x", strings.NewReader(tt.body)))
		if w.Code != tt.want {
			t.Errorf("%s with body %q = %d, want %d", tt.method, tt.body, w.Code, tt.want)
		}
		if tt.want == 400 && !strings.Contains(w.Body.String(), tt.method+" takes no body") {
			t.Errorf("%s: error = %s, want it to say %s takes no body", tt.method, w.Body.String(), tt.method)
		}
	}
}
