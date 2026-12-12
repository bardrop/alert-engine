package rule

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/bardrop/alert-engine/app/condition"
)

// Repository stores rules in SQLite.
type Repository struct{ db *sql.DB }

// NewRepository returns a Repository over db.
func NewRepository(db *sql.DB) *Repository { return &Repository{db: db} }

func (r *Repository) insert(ctx context.Context, x Rule) error {
	symbols, err := json.Marshal(x.Symbols)
	if err != nil {
		return err
	}
	_, err = r.db.ExecContext(ctx,
		`INSERT INTO rules (rule_id, user_id, name, symbols, condition, kind, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		x.ID, x.UserID, x.Name, string(symbols), string(x.Condition), string(x.Kind), x.CreatedAt.UnixNano())
	return err
}

// delete removes the rule and its evaluation state in one transaction.
func (r *Repository) delete(ctx context.Context, userID, ruleID string) (Rule, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return Rule{}, err
	}
	defer func() { _ = tx.Rollback() }()
	rules, err := query(ctx, tx, `WHERE user_id = ? AND rule_id = ?`, userID, ruleID)
	if err != nil {
		return Rule{}, err
	}
	if len(rules) == 0 {
		return Rule{}, ErrNotFound
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM rules WHERE rule_id = ?`, ruleID); err != nil {
		return Rule{}, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM rule_state WHERE rule_id = ?`, ruleID); err != nil {
		return Rule{}, err
	}
	return rules[0], tx.Commit()
}

func (r *Repository) byUser(ctx context.Context, userID string) ([]Rule, error) {
	return query(ctx, r.db, `WHERE user_id = ? ORDER BY created_at, rule_id`, userID)
}

func (r *Repository) all(ctx context.Context) ([]Rule, error) {
	return query(ctx, r.db, `ORDER BY created_at, rule_id`)
}

type querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func query(ctx context.Context, q querier, where string, args ...any) ([]Rule, error) {
	rows, err := q.QueryContext(ctx,
		`SELECT rule_id, user_id, name, symbols, condition, created_at FROM rules `+where, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []Rule
	for rows.Next() {
		var x Rule
		var symbols, cond string
		var created int64
		if err := rows.Scan(&x.ID, &x.UserID, &x.Name, &symbols, &cond, &created); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(symbols), &x.Symbols); err != nil {
			return nil, fmt.Errorf("rule %s: symbols: %w", x.ID, err)
		}
		x.Condition = json.RawMessage(cond)
		// Parse again rather than trust the stored kind: the parsed tree is
		// what the evaluators run.
		if x.Parsed, err = condition.Parse(x.Condition); err != nil {
			return nil, fmt.Errorf("rule %s: stored condition no longer parses: %w", x.ID, err)
		}
		x.Kind = x.Parsed.Kind
		x.CreatedAt = time.Unix(0, created).UTC()
		out = append(out, x)
	}
	return out, rows.Err()
}
