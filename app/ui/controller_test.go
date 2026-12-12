package ui

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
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

// The API docs page shows /openapi.json with Swagger UI, serves every file it
// loads, and never sends the description to swagger.io's online validator.
// The main page links to it.
func TestServesSwaggerUI(t *testing.T) {
	r := newRouter()
	w := get(r, "/docs")
	if w.Code != http.StatusOK || !strings.HasPrefix(w.Header().Get("Content-Type"), "text/html") {
		t.Fatalf("GET /docs = %d %q", w.Code, w.Header().Get("Content-Type"))
	}
	refs := regexp.MustCompile(`(?:src|href)="([^"]+)"`).FindAllStringSubmatch(w.Body.String(), -1)
	if len(refs) != 3 {
		t.Fatalf("the docs page loads %d files, want 3: the CSS, the bundle and the start script", len(refs))
	}
	types := map[string]string{".css": "text/css", ".js": "text/javascript"}
	for _, ref := range refs {
		path := ref[1]
		res := get(r, path)
		want := types[path[strings.LastIndex(path, "."):]]
		if res.Code != http.StatusOK || want == "" || !strings.HasPrefix(res.Header().Get("Content-Type"), want) {
			t.Errorf("GET %s = %d %q", path, res.Code, res.Header().Get("Content-Type"))
		}
	}
	start := get(r, "/docs/start.js").Body.String()
	for _, s := range []string{`url: '/openapi.json'`, `validatorUrl: null`} {
		if !strings.Contains(start, s) {
			t.Errorf("start.js lacks %s", s)
		}
	}
	if !strings.Contains(get(r, "/").Body.String(), `href="/docs"`) {
		t.Error("the main page does not link to /docs")
	}
}

// Swagger UI's files are big and fixed for a build: they go gzipped to
// browsers that take it, and are cached for a year, as their path names the
// version.
func TestSwaggerFilesAreGzippedAndCached(t *testing.T) {
	r := newRouter()
	path := "/docs/" + swaggerUIVersion + "/swagger-ui-bundle.js"
	plain := get(r, path)
	if plain.Code != http.StatusOK || plain.Header().Get("Content-Encoding") != "" || !bytes.Equal(plain.Body.Bytes(), swaggerBundle) {
		t.Fatalf("GET %s, no gzip asked = %d, encoding %q", path, plain.Code, plain.Header().Get("Content-Encoding"))
	}
	req := httptest.NewRequest(http.MethodGet, path, nil)
	req.Header.Set("Accept-Encoding", "gzip, deflate, br")
	zipped := httptest.NewRecorder()
	r.ServeHTTP(zipped, req)
	if zipped.Header().Get("Content-Encoding") != "gzip" || zipped.Body.Len() >= len(swaggerBundle)/2 {
		t.Fatalf("GET %s with gzip: encoding %q, %d bytes for %d", path, zipped.Header().Get("Content-Encoding"), zipped.Body.Len(), len(swaggerBundle))
	}
	zr, err := gzip.NewReader(bytes.NewReader(zipped.Body.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if body, err := io.ReadAll(zr); err != nil || !bytes.Equal(body, swaggerBundle) {
		t.Errorf("the gzipped body is not the bundle (%v)", err)
	}
	for _, res := range []*httptest.ResponseRecorder{plain, zipped} {
		if cc := res.Header().Get("Cache-Control"); cc != "public, max-age=31536000, immutable" {
			t.Errorf("Cache-Control %q", cc)
		}
		if v := res.Header().Get("Vary"); v != "Accept-Encoding" {
			t.Errorf("Vary %q, want Accept-Encoding: caches must keep both forms apart", v)
		}
	}
}

func TestTakesGzip(t *testing.T) {
	tests := []struct {
		accept string
		want   bool
	}{
		{"gzip", true},
		{"gzip, deflate, br", true},
		{"deflate, GZIP;q=0.5", true},
		{"br", false},
		{"", false},
		{"gzip;q=0", false},
		{"gzip; q=0.000", false},
	}
	for _, tt := range tests {
		if got := takesGzip(tt.accept); got != tt.want {
			t.Errorf("takesGzip(%q) = %v, want %v", tt.accept, got, tt.want)
		}
	}
}
