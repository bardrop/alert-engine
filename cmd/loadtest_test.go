package cmd

import (
	"context"
	"encoding/json"
	"log/slog"
	"maps"
	"math/rand/v2"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bardrop/alert-engine/app/alert"
	"github.com/bardrop/alert-engine/app/condition"
	"github.com/bardrop/alert-engine/app/engine"
	"github.com/bardrop/alert-engine/app/market"
	"github.com/bardrop/alert-engine/app/rule"
	"github.com/bardrop/alert-engine/internal/db"
	"github.com/bardrop/alert-engine/internal/web"
)

func TestMakeRules(t *testing.T) {
	rules := makeRules(rand.New(rand.NewPCG(1, 0)), 30, 300, 50)
	perUser := map[string]int{}
	withRSI := 0
	for i, r := range rules {
		perUser[r.user]++
		if n := len(r.Symbols); n < 1 || n > 3 {
			t.Fatalf("rule %d has %d symbols, want 1 to 3", i, n)
		}
		for j, s := range r.Symbols {
			if !strings.HasPrefix(s, engine.EvalPrefix) || slices.Contains(r.Symbols[:j], s) {
				t.Fatalf("rule %d symbols %v: want distinct EVAL: symbols", i, r.Symbols)
			}
		}
		// The engine's own parser must accept the condition as a stream rule.
		raw, err := json.Marshal(r.Condition)
		if err != nil {
			t.Fatal(err)
		}
		c, err := condition.Parse(raw)
		if err != nil {
			t.Fatalf("rule %d: %v", i, err)
		}
		if c.Kind != condition.Stream {
			t.Fatalf("rule %d is %s, want stream", i, c.Kind)
		}
		if len(c.Indicators) > 0 {
			withRSI++
		}
	}
	if len(perUser) != 30 {
		t.Fatalf("rules went to %d users, want 30", len(perUser))
	}
	for u, n := range perUser {
		if n != 10 {
			t.Fatalf("user %s has %d rules, want 10", u, n)
		}
	}
	if withRSI < 15 || withRSI > 45 {
		t.Fatalf("%d of 300 rules read rsi, want about 30", withRSI)
	}
}

func TestTickSourceMovesTimeForward(t *testing.T) {
	src := newTickSource(1, 1, 4, 10) // sender 1 of 4 owns symbols 1, 5 and 9
	now := time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)
	last := map[string]time.Time{}
	for range 3 {
		// The clock does not move, and each batch repeats symbols: every
		// symbol's timestamps must still go up.
		for _, tk := range src.next(7, now) {
			ts, err := web.ParseTime(tk.Timestamp)
			if err != nil {
				t.Fatal(err)
			}
			if prev, ok := last[tk.Symbol]; ok && !ts.After(prev) {
				t.Fatalf("%s: %s after %s, want later", tk.Symbol, tk.Timestamp, web.FormatTime(prev))
			}
			last[tk.Symbol] = ts
		}
	}
	got := slices.Sorted(maps.Keys(last))
	if want := []string{"EVAL:S10", "EVAL:S2", "EVAL:S6"}; !slices.Equal(got, want) {
		t.Fatalf("symbols = %v, want %v", got, want)
	}
}

func TestPercentile(t *testing.T) {
	var d []time.Duration
	for i := 1; i <= 10; i++ {
		d = append(d, time.Duration(i)*time.Millisecond)
	}
	tests := []struct {
		p    float64
		want time.Duration
	}{{50, 5 * time.Millisecond}, {95, 10 * time.Millisecond}, {100, 10 * time.Millisecond}, {1, time.Millisecond}}
	for _, tt := range tests {
		if got := percentile(d, tt.p); got != tt.want {
			t.Errorf("p%v = %v, want %v", tt.p, got, tt.want)
		}
	}
	if got := percentile(nil, 99); got != 0 {
		t.Errorf("p99 of nothing = %v, want 0", got)
	}
}

// TestLoadtestEndToEnd runs a small load test against the real routes, engine
// and database.
func TestLoadtestEndToEnd(t *testing.T) {
	conn, err := db.Open(filepath.Join(t.TempDir(), "load.db"))
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.DiscardHandler)
	// EVAL: symbols never use the live feed or the history API, so idle
	// real ones are enough.
	eng := engine.New(conn, market.NewStream("", nil, log), market.NewClient("", "", market.NewLimiter(1), log), log)
	if err := eng.Load(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	router := web.NewRouter(log)
	rule.NewController(rule.NewService(rule.NewRepository(conn), eng)).Register(&router.RouterGroup)
	alert.NewController(alert.NewRepository(conn)).Register(&router.RouterGroup)
	engine.NewController(eng).Register(router.Group("/eval", web.BearerAuth("secret")))
	srv := httptest.NewServer(router)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- eng.Run(ctx) }()
	t.Cleanup(func() {
		srv.Close()
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
		_ = conn.Close()
	})

	o := loadtestOpts{url: srv.URL, token: "secret", users: 5, rules: 40, symbols: 20, ticks: 2000, batch: 50, senders: 4, seed: 1}
	rep, err := runLoadtest(ctx, o, log)
	if err != nil {
		t.Fatal(err)
	}
	if rep.rules != 40 || rep.ticks != 2000 || len(rep.postLat) != 40 {
		t.Fatalf("rules %d, ticks %d, requests %d; want 40, 2000, 40", rep.rules, rep.ticks, len(rep.postLat))
	}
	if rep.alerts == 0 || len(rep.alertLat) != rep.alerts {
		t.Fatalf("alerts %d with %d latencies, want some, one latency each", rep.alerts, len(rep.alertLat))
	}
	if rep.duplicates != 0 {
		t.Fatalf("duplicate alert_ids = %d, want 0", rep.duplicates)
	}
	if !strings.Contains(rep.String(), "duplicate alert_ids: 0") {
		t.Fatalf("report:\n%s", rep)
	}
}
