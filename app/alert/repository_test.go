package alert

import (
	"context"
	"database/sql"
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

// InsertNew skips an alert whose ID is stored; Insert, which the engine
// uses, still fails on it.
func TestInsertNewSkipsStoredIDs(t *testing.T) {
	conn, err := db.Open(filepath.Join(t.TempDir(), "a.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ctx := context.Background()
	repo := NewRepository(conn)
	at := time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)
	a := Alert{ID: "r1:AAPL:2026-12-11", UserID: "u1", RuleID: "r1", Symbol: "AAPL", TriggeredAt: at, DetectedAt: at}
	b := Alert{ID: "r1:AAPL:2026-12-12", UserID: "u1", RuleID: "r1", Symbol: "AAPL", TriggeredAt: at, DetectedAt: at}
	insert := func(add func(context.Context, *sql.Tx, []Alert) error, alerts ...Alert) error {
		tx, err := conn.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		if err := add(ctx, tx, alerts); err != nil {
			return err
		}
		return tx.Commit()
	}
	if err := insert(repo.Insert, a); err != nil {
		t.Fatal(err)
	}
	if err := insert(repo.InsertNew, a, b); err != nil {
		t.Fatalf("InsertNew = %v, want the stored alert skipped", err)
	}
	if err := insert(repo.Insert, a); err == nil {
		t.Error("Insert of a stored ID = nil, want an error")
	}
	if out, err := repo.Since(ctx, "u1", time.Time{}, 10); err != nil || len(out) != 2 {
		t.Fatalf("alerts = %+v (%v), want 2", out, err)
	}
}
