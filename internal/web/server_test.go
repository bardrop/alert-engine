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

func TestBearerAuth(t *testing.T) {
	r := newTestRouter()
	r.Group("/eval", BearerAuth("secret")).POST("/ticks", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"accepted": 0})
	})

	cases := []struct {
		name, auth string
		want       int
	}{
		{"no header", "", http.StatusUnauthorized},
		{"wrong token", "Bearer nope", http.StatusUnauthorized},
		{"wrong scheme", "Basic secret", http.StatusUnauthorized},
		{"right token", "Bearer secret", http.StatusOK},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := serve(r, http.MethodPost, "/eval/ticks", tc.auth)
			if w.Code != tc.want {
				t.Fatalf("status = %d, want %d (%s)", w.Code, tc.want, w.Body.String())
			}
			if tc.want == http.StatusUnauthorized && !strings.Contains(w.Body.String(), `"error":`) {
				t.Fatalf("401 body has no error reason: %s", w.Body.String())
			}
		})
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
