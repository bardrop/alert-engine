package rule

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/bardrop/alert-engine/app/alert"
	"github.com/bardrop/alert-engine/internal/db"
)

func TestStateStoreSavesStateWithAlerts(t *testing.T) {
	conn, err := db.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ctx := context.Background()
	svc := NewService(NewRepository(conn))
	r, err := svc.Create(ctx, "u1", []byte(`{"name":"n","symbols":["AAPL"],"condition":{"news":{}}}`))
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)
	fired := func(ruleID string) []alert.Alert {
		return []alert.Alert{{ID: ruleID + ":AAPL:news:x1", UserID: "u1", RuleID: ruleID, Symbol: "AAPL", TriggeredAt: at, DetectedAt: at}}
	}
	store := NewStateStore(conn)
	err = store.Save(ctx, "AAPL", []StateUpdate{
		{RuleID: r.ID, State: map[string]int{"n": 1}, Alerts: fired(r.ID)},
		{RuleID: "r_deleted", State: map[string]int{"n": 2}, Alerts: fired("r_deleted")}, // skipped: no such rule
	})
	if err != nil {
		t.Fatal(err)
	}
	states, err := store.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(states) != 1 || string(states[Pair{r.ID, "AAPL"}]) != `{"n":1}` {
		t.Fatalf("states = %v, want only %s's", states, r.ID)
	}
	as, err := alert.NewRepository(conn).Since(ctx, "u1", time.Time{}, 10)
	if err != nil || len(as) != 1 || as[0].RuleID != r.ID {
		t.Fatalf("alerts = %+v (%v), want one for %s", as, err, r.ID)
	}
	var st map[string]int
	if err := json.Unmarshal(states[Pair{r.ID, "AAPL"}], &st); err != nil || st["n"] != 1 {
		t.Fatalf("state = %v (%v)", st, err)
	}
}
