package alert

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"
)

// Repository reads and writes the alerts table.
type Repository struct{ db *sql.DB }

// NewRepository returns a Repository over db.
func NewRepository(db *sql.DB) *Repository { return &Repository{db: db} }

const insertAlert = `INSERT INTO alerts (alert_id, user_id, rule_id, symbol, triggered_at, detected_at, "values") VALUES (?, ?, ?, ?, ?, ?, ?)`

// Insert adds alerts inside the caller's transaction, so they commit together
// with the rule state that produced them. An alert whose ID already exists is
// an error: it would mean the state and the alerts went out of step.
func (r *Repository) Insert(ctx context.Context, tx *sql.Tx, alerts []Alert) error {
	return insert(ctx, tx, insertAlert, alerts)
}

// InsertNew is Insert that skips an alert whose ID is already stored, and
// keeps the stored one. The daily and news workers use it: their IDs come
// from the data (a candle date, a release ID), which can show up again.
func (r *Repository) InsertNew(ctx context.Context, tx *sql.Tx, alerts []Alert) error {
	return insert(ctx, tx, insertAlert+` ON CONFLICT (alert_id) DO NOTHING`, alerts)
}

func insert(ctx context.Context, tx *sql.Tx, query string, alerts []Alert) error {
	if len(alerts) == 0 {
		return nil
	}
	stmt, err := tx.PrepareContext(ctx, query)
	if err != nil {
		return err
	}
	defer func() { _ = stmt.Close() }()
	for _, a := range alerts {
		values, err := json.Marshal(a.Values)
		if err != nil {
			return fmt.Errorf("alert %s: values: %w", a.ID, err)
		}
		if _, err := stmt.ExecContext(ctx, a.ID, a.UserID, a.RuleID, a.Symbol,
			a.TriggeredAt.UnixNano(), a.DetectedAt.UnixNano(), string(values)); err != nil {
			return fmt.Errorf("alert %s: %w", a.ID, err)
		}
	}
	return nil
}

// Since returns a user's alerts detected at or after since, oldest first.
func (r *Repository) Since(ctx context.Context, userID string, since time.Time, limit int) ([]Alert, error) {
	rows, err := r.db.QueryContext(ctx,
		`SELECT alert_id, rule_id, symbol, triggered_at, detected_at, "values" FROM alerts
		 WHERE user_id = ? AND detected_at >= ? ORDER BY detected_at, alert_id LIMIT ?`,
		userID, since.UnixNano(), limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := []Alert{}
	for rows.Next() {
		a := Alert{UserID: userID}
		var triggered, detected int64
		var values string
		if err := rows.Scan(&a.ID, &a.RuleID, &a.Symbol, &triggered, &detected, &values); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(values), &a.Values); err != nil {
			return nil, fmt.Errorf("alert %s: values: %w", a.ID, err)
		}
		a.TriggeredAt = time.Unix(0, triggered).UTC()
		a.DetectedAt = time.Unix(0, detected).UTC()
		out = append(out, a)
	}
	return out, rows.Err()
}
