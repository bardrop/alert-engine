package engine

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/bardrop/alert-engine/app/alert"
	"github.com/bardrop/alert-engine/app/condition"
)

// repository loads and saves the loop's state.
type repository struct {
	db     *sql.DB
	alerts *alert.Repository
}

func (r *repository) loadRuleStates(ctx context.Context) (map[stateKey]condition.State, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT rule_id, symbol, state FROM rule_state`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := map[stateKey]condition.State{}
	for rows.Next() {
		var k stateKey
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

func (r *repository) loadSymbols(ctx context.Context) (map[string]symbolState, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT symbol, state FROM symbol_state`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := map[string]symbolState{}
	for rows.Next() {
		var name, raw string
		if err := rows.Scan(&name, &raw); err != nil {
			return nil, err
		}
		var st symbolState
		if err := json.Unmarshal([]byte(raw), &st); err != nil {
			return nil, fmt.Errorf("symbol_state %s: %w", name, err)
		}
		out[name] = st
	}
	return out, rows.Err()
}

// loadCandles calls add for every saved closed candle, oldest first per
// (symbol, interval).
func (r *repository) loadCandles(ctx context.Context, add func(symbol, interval string, c candle)) error {
	rows, err := r.db.QueryContext(ctx, `SELECT symbol, interval, start, close, last FROM candles ORDER BY symbol, interval, start`)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var sym, interval string
		var start, last int64
		var c candle
		if err := rows.Scan(&sym, &interval, &start, &c.close, &last); err != nil {
			return err
		}
		c.start, c.last = time.Unix(0, start).UTC(), fromUnixNano(last)
		add(sym, interval, c)
	}
	return rows.Err()
}

// commit saves one batch in one transaction: the alerts and the state that
// produced them.
func (r *repository) commit(ctx context.Context, b *batch) (err error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()
	if err := r.alerts.Insert(ctx, tx, b.alerts); err != nil {
		return err
	}
	ruleStmt, err := tx.PrepareContext(ctx, `INSERT INTO rule_state (rule_id, symbol, state) VALUES (?, ?, ?)
		ON CONFLICT (rule_id, symbol) DO UPDATE SET state = excluded.state`)
	if err != nil {
		return err
	}
	defer func() { _ = ruleStmt.Close() }()
	for _, sl := range b.slots {
		if sl.removed {
			continue
		}
		raw, err := json.Marshal(sl.st)
		if err != nil {
			return err
		}
		if _, err := ruleStmt.ExecContext(ctx, sl.rule.ID, sl.sym.name, string(raw)); err != nil {
			return err
		}
	}
	symStmt, err := tx.PrepareContext(ctx, `INSERT INTO symbol_state (symbol, state) VALUES (?, ?)
		ON CONFLICT (symbol) DO UPDATE SET state = excluded.state`)
	if err != nil {
		return err
	}
	defer func() { _ = symStmt.Close() }()
	for _, s := range b.symbols {
		st := symbolState{Price: s.price, Time: unixNano(s.time), Minute: unixNano(s.minute)}
		for interval, sr := range s.series {
			if sr.open != nil {
				if st.Open == nil {
					st.Open = map[string]savedCandle{}
				}
				st.Open[interval] = savedCandle{Start: sr.open.start.UnixNano(), Close: sr.open.close, Last: unixNano(sr.open.last)}
			}
			if err := saveCandles(ctx, tx, s.name, sr); err != nil {
				return err
			}
		}
		raw, err := json.Marshal(st)
		if err != nil {
			return err
		}
		if _, err := symStmt.ExecContext(ctx, s.name, string(raw)); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// saveCandles writes what changed in a series since the last commit.
func saveCandles(ctx context.Context, tx *sql.Tx, sym string, sr *series) error {
	write := sr.added
	if sr.rewrite {
		if _, err := tx.ExecContext(ctx, `DELETE FROM candles WHERE symbol = ? AND interval = ?`, sym, sr.interval); err != nil {
			return err
		}
		write = sr.closed
	}
	for _, c := range write {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO candles (symbol, interval, start, close, last) VALUES (?, ?, ?, ?, ?)
			 ON CONFLICT (symbol, interval, start) DO UPDATE SET close = excluded.close, last = excluded.last`,
			sym, sr.interval, c.start.UnixNano(), c.close, unixNano(c.last)); err != nil {
			return err
		}
	}
	if sr.trimmed && len(sr.closed) > 0 {
		if _, err := tx.ExecContext(ctx, `DELETE FROM candles WHERE symbol = ? AND interval = ? AND start < ?`,
			sym, sr.interval, sr.closed[0].start.UnixNano()); err != nil {
			return err
		}
	}
	return nil
}
