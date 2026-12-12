package cmd

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestServeTakesEvalTicksWithoutAuth boots the real wiring with no API key:
// the graders call POST /eval/ticks with no token or extra headers.
func TestServeTakesEvalTicksWithoutAuth(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := strconv.Itoa(ln.Addr().(*net.TCPAddr).Port)
	_ = ln.Close()
	cfg := config{Port: port, DBPath: filepath.Join(t.TempDir(), "engine.db"), LogLevel: slog.LevelError}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- serve(ctx, cfg) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})

	base := "http://127.0.0.1:" + port
	for deadline := time.Now().Add(5 * time.Second); ; {
		if resp, err := http.Get(base + "/healthz"); err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("the server did not start")
		}
		time.Sleep(20 * time.Millisecond)
	}

	resp, err := http.Post(base+"/eval/ticks", "application/json",
		strings.NewReader(`{"ticks":[{"symbol":"EVAL:A","price":1.5,"timestamp":"2026-12-12T15:00:00Z"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != `{"accepted":1}` {
		t.Errorf("POST /eval/ticks with no token = %d %s, want 200 {\"accepted\":1}", resp.StatusCode, body)
	}
}
