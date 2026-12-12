package web

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

// clientLines returns the "new client" lines in a JSON log.
func clientLines(t *testing.T, log string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for line := range strings.Lines(log) {
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("bad log line %q: %v", line, err)
		}
		if m["msg"] == "new client" {
			out = append(out, m)
		}
	}
	return out
}

// get sends GET path through r with Fly-Client-IP set to ip ("" sends none).
func get(r http.Handler, path, ip string) {
	req := httptest.NewRequest(http.MethodGet, path, nil)
	if ip != "" {
		req.Header.Set("Fly-Client-IP", ip)
	}
	r.ServeHTTP(httptest.NewRecorder(), req)
}

// The first request from each client IP logs one line, with the IP, method
// and path: a watcher reads it to see when someone new starts calling. The
// same IP again logs nothing, and neither does a request without Fly's
// header (its health checks, calls from inside) or with one that is not an IP.
func TestClientLogNamesEachNewIPOnce(t *testing.T) {
	var buf bytes.Buffer
	r := NewRouter(slog.New(slog.NewJSONHandler(&buf, nil)))

	get(r, "/openapi.json", "203.0.113.7")
	get(r, "/healthz", "203.0.113.7")
	get(r, "/healthz", "")
	get(r, "/healthz", "not an ip")
	get(r, "/users/u1/rules", "2001:db8::1")

	lines := clientLines(t, buf.String())
	if len(lines) != 2 {
		t.Fatalf("%d new client lines, want 2:\n%s", len(lines), buf.String())
	}
	want := []map[string]any{
		{"level": "INFO", "ip": "203.0.113.7", "method": "GET", "path": "/openapi.json"},
		{"level": "INFO", "ip": "2001:db8::1", "method": "GET", "path": "/users/u1/rules"},
	}
	for i, w := range want {
		for k, v := range w {
			if lines[i][k] != v {
				t.Errorf("line %d: %s = %v, want %v", i, k, lines[i][k], v)
			}
		}
	}
}

// The seen set is bounded: once it holds maxClients IPs it starts over, so an
// IP seen before is logged again instead of memory growing without end.
func TestClientLogForgetsAllWhenFull(t *testing.T) {
	var buf bytes.Buffer
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(ClientLog(slog.New(slog.NewJSONHandler(&buf, nil))))
	r.GET("/healthz", func(c *gin.Context) { c.Status(http.StatusOK) })
	for i := range maxClients {
		get(r, "/healthz", fmt.Sprintf("10.%d.%d.%d", i>>16&255, i>>8&255, i&255))
	}
	get(r, "/healthz", "10.0.0.0") // the first IP again: still remembered
	if n := len(clientLines(t, buf.String())); n != maxClients {
		t.Fatalf("%d lines after %d IPs and a repeat, want %d", n, maxClients, maxClients)
	}
	get(r, "/healthz", "198.51.100.1") // a new IP: the set is full, so it starts over
	get(r, "/healthz", "10.0.0.0")     // forgotten: logged again
	if n := len(clientLines(t, buf.String())); n != maxClients+2 {
		t.Errorf("%d lines, want %d: a full set starts over", n, maxClients+2)
	}
}
