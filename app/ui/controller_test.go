package ui

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/bardrop/alert-engine/internal/web"
)

func newRouter() *gin.Engine {
	r := web.NewRouter(slog.New(slog.DiscardHandler))
	NewController().Register(&r.RouterGroup)
	return r
}

func get(r http.Handler, path string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
	return w
}

func TestServesPageAndAPIDescription(t *testing.T) {
	r := newRouter()

	w := get(r, "/")
	if w.Code != http.StatusOK || !strings.HasPrefix(w.Header().Get("Content-Type"), "text/html") {
		t.Fatalf("GET / = %d %q", w.Code, w.Header().Get("Content-Type"))
	}

	w = get(r, "/openapi.json")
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

func TestServesFont(t *testing.T) {
	r := newRouter()
	for _, tc := range []struct{ path, contentType, cache string }{
		{"/fonts/montserrat-latin.woff2", "font/woff2", "public, max-age=31536000, immutable"},
		{"/fonts/OFL.txt", "text/plain; charset=utf-8", ""},
	} {
		w := get(r, tc.path)
		if w.Code != http.StatusOK {
			t.Errorf("GET %s = %d, want 200", tc.path, w.Code)
		}
		if got := w.Header().Get("Content-Type"); got != tc.contentType {
			t.Errorf("GET %s Content-Type = %q, want %q", tc.path, got, tc.contentType)
		}
		if w.Body.Len() == 0 {
			t.Errorf("GET %s has an empty body", tc.path)
		}
		if tc.cache != "" && w.Header().Get("Cache-Control") != tc.cache {
			t.Errorf("GET %s Cache-Control = %q, want %q", tc.path, w.Header().Get("Cache-Control"), tc.cache)
		}
	}
	if !strings.HasPrefix(get(r, "/fonts/montserrat-latin.woff2").Body.String(), "wOF2") {
		t.Error("the font is not a WOFF2 file")
	}
}

// Every /fonts/ path the page names is served, so renaming a file cannot
// quietly drop the page back to a system font.
func TestPageFontsAreServed(t *testing.T) {
	r := newRouter()
	paths := regexp.MustCompile(`/fonts/[A-Za-z0-9._-]+`).FindAllString(string(page), -1)
	if len(paths) == 0 {
		t.Fatal("index.html names no file under /fonts/")
	}
	for _, p := range paths {
		if w := get(r, p); w.Code != http.StatusOK {
			t.Errorf("index.html loads %s, which answers %d", p, w.Code)
		}
	}
}

// The page must work offline from other origins: no CDN, no web font host.
// The SVG namespace is an identifier, not a request.
func TestPageLoadsNothingFromOtherOrigins(t *testing.T) {
	body := strings.ReplaceAll(string(page), "http://www.w3.org/2000/svg", "")
	if m := regexp.MustCompile(`(?i)(https?:)?//[a-z0-9.-]+\.[a-z]{2,}`).FindString(body); m != "" {
		t.Errorf("index.html points at another origin: %s", m)
	}
}
