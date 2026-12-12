package alert

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"testing"
	"time"

	"github.com/bardrop/alert-engine/internal/db"
	"github.com/bardrop/alert-engine/internal/web"
)

func TestSinceFormats(t *testing.T) {
	conn, err := db.Open(filepath.Join(t.TempDir(), "t.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	repo := NewRepository(conn)

	base := time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)
	tx, err := conn.Begin()
	if err != nil {
		t.Fatal(err)
	}
	for i, d := range []time.Duration{-time.Second, 123 * time.Millisecond, time.Hour} {
		a := Alert{ID: "r:EVAL:A:" + string(rune('1'+i)), UserID: "u1", RuleID: "r", Symbol: "EVAL:A",
			TriggeredAt: base.Add(d), DetectedAt: base.Add(d), Values: map[string]float64{"price": 1}}
		if err := repo.Insert(context.Background(), tx, []Alert{a}); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	r := web.NewRouter(slog.New(slog.DiscardHandler))
	NewController(repo).Register(&r.RouterGroup)
	get := func(since string) (int, []map[string]any) {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest("GET", "/users/u1/alerts?since="+url.QueryEscape(since), nil))
		var out struct {
			Alerts []map[string]any `json:"alerts"`
			Error  string           `json:"error"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
			t.Fatalf("since %q: %v", since, err)
		}
		return w.Code, out.Alerts
	}

	tests := []struct {
		since string
		want  int
	}{
		{"", 3},
		{"2026-12-12T15:00:00Z", 2},
		{"2026-12-12T15:00:00.123Z", 2},
		{"2026-12-12T15:00:00.124Z", 1},
		{"2026-12-12T19:00:00+04:00", 2},
		{"2026-12-12", 3},
		{"1797087600", 2}, // unix seconds for 2026-12-12T15:00:00Z
	}
	for _, tt := range tests {
		code, alerts := get(tt.since)
		if code != 200 || len(alerts) != tt.want {
			t.Errorf("since %q: status %d, %d alerts, want 200 and %d", tt.since, code, len(alerts), tt.want)
		}
	}
	if code, _ := get("abc"); code != 400 {
		t.Errorf("since abc: status %d, want 400", code)
	}

	// Shape and order: oldest first, every field present, times in RFC 3339 UTC.
	_, alerts := get("")
	first := alerts[0]
	for _, k := range []string{"alert_id", "rule_id", "symbol", "triggered_at", "detected_at", "values"} {
		if _, ok := first[k]; !ok {
			t.Fatalf("alert lacks %q: %v", k, first)
		}
	}
	if first["triggered_at"] != "2026-12-12T14:59:59.000Z" {
		t.Fatalf("triggered_at = %v", first["triggered_at"])
	}
}
