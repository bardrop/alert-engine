package rule

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/bardrop/alert-engine/app/alert"
)

// StateStore keeps the per (rule, symbol) state of the workers that fire
// rules outside the stream loop (daily and news), and commits it with the
// alerts it produced, so each firing is stored exactly once.
type StateStore struct {
	db     *sql.DB
	alerts *alert.Repository
}

// NewStateStore returns a StateStore over db.
func NewStateStore(db *sql.DB) *StateStore {
	return &StateStore{db: db, alerts: alert.NewRepository(db)}
}

// Pair is one rule on one symbol.
type Pair struct{ RuleID, Symbol string }

// Load returns every stored state as JSON, for the worker that owns the rule
// to decode.
func (s *StateStore) Load(ctx context.Context) (map[Pair]json.RawMessage, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT rule_id, symbol, state FROM rule_state`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := map[Pair]json.RawMessage{}
	for rows.Next() {
		var p Pair
		var state string
		if err := rows.Scan(&p.RuleID, &p.Symbol, &state); err != nil {
			return nil, err
		}
		out[p] = json.RawMessage(state)
	}
	return out, rows.Err()
}

// StateUpdate is a pair's new state and the alerts it produced on the way.
type StateUpdate struct {
	RuleID string
	State  any // stored as JSON
	Alerts []alert.Alert
}

// Save stores one symbol's updates in one transaction, each pair's alerts
// with the state that produced them. A rule deleted since it was evaluated is
// skipped, so it cannot fire after its deletion. An alert already stored is
// skipped too, so it cannot block the state.
func (s *StateStore) Save(ctx context.Context, symbol string, updates []StateUpdate) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	for _, u := range updates {
		var one int
		err := tx.QueryRowContext(ctx, `SELECT 1 FROM rules WHERE rule_id = ?`, u.RuleID).Scan(&one)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return err
		}
		state, err := json.Marshal(u.State)
		if err != nil {
			return fmt.Errorf("rule_state %s/%s: %w", u.RuleID, symbol, err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO rule_state (rule_id, symbol, state) VALUES (?, ?, ?)
			ON CONFLICT (rule_id, symbol) DO UPDATE SET state = excluded.state`, u.RuleID, symbol, string(state)); err != nil {
			return err
		}
		if err := s.alerts.InsertNew(ctx, tx, u.Alerts); err != nil {
			return err
		}
	}
	return tx.Commit()
}
