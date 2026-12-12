package alert

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/bardrop/alert-engine/internal/db"
)

func TestValuesKeepNumbersAndText(t *testing.T) {
	conn, err := db.Open(filepath.Join(t.TempDir(), "a.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ctx := context.Background()
	at := time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)
	in := Alert{ID: "r1:AAPL:news:x1", UserID: "u1", RuleID: "r1", Symbol: "AAPL", TriggeredAt: at, DetectedAt: at,
		Values: map[string]any{"title": "Apple announces a dividend", "release_id": "x1"}}
	stream := Alert{ID: "r2:AAPL:1", UserID: "u1", RuleID: "r2", Symbol: "AAPL", TriggeredAt: at, DetectedAt: at,
		Values: Numbers(map[string]float64{"price": 1})}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := NewRepository(conn).Insert(ctx, tx, []Alert{in, stream}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	out, err := NewRepository(conn).Since(ctx, "u1", time.Time{}, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 2 || out[0].Values["title"] != "Apple announces a dividend" || out[1].Values["price"] != 1.0 {
		t.Fatalf("alerts = %+v", out)
	}
}
