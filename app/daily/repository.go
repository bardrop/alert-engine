package daily

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/bardrop/alert-engine/app/alert"
	"github.com/bardrop/alert-engine/app/condition"
)

// repository stores what the worker learns: each (rule, symbol) pair's state
// in rule_state, and the alerts that state produced.
type repository struct {
	db     *sql.DB
	alerts *alert.Repository
}

func newRepository(db *sql.DB) *repository {
	return &repository{db: db, alerts: alert.NewRepository(db)}
}

type pairKey struct{ rule, symbol string }

// states returns every stored pair state.
func (r *repository) states(ctx context.Context) (map[pairKey]condition.State, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT rule_id, symbol, state FROM rule_state`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := map[pairKey]condition.State{}
	for rows.Next() {
		var k pairKey
		var raw string
		if err := rows.Scan(&k.rule, &k.symbol, &raw); err != nil {
			return nil, err
		}
		var st condition.State
		if err := json.Unmarshal([]byte(raw), &st); err != nil {
			return nil, fmt.Errorf("rule_state %s/%s: %w", k.rule, k.symbol, err)
		}
		out[k] = st
	}
	return out, rows.Err()
}

// update is a pair's new state and the alerts it produced on the way.
type update struct {
	ruleID string
	state  condition.State
	alerts []alert.Alert
}

// save stores one symbol's updates in one transaction, each pair's alerts
// with the state that produced them, so a firing is stored exactly once. A
// rule deleted since it was evaluated is skipped: it cannot fire after its
// deletion.
func (r *repository) save(ctx context.Context, symbol string, updates []update) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	for _, u := range updates {
		var one int
		err := tx.QueryRowContext(ctx, `SELECT 1 FROM rules WHERE rule_id = ?`, u.ruleID).Scan(&one)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return err
		}
		state, err := json.Marshal(u.state)
		if err != nil {
			return fmt.Errorf("rule_state %s/%s: %w", u.ruleID, symbol, err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO rule_state (rule_id, symbol, state) VALUES (?, ?, ?)
			ON CONFLICT (rule_id, symbol) DO UPDATE SET state = excluded.state`, u.ruleID, symbol, string(state)); err != nil {
			return err
		}
		if err := r.alerts.Insert(ctx, tx, u.alerts); err != nil {
			return err
		}
	}
	return tx.Commit()
}
