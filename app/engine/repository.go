package engine

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"slices"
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

const (
	blockLen    = 64 // candles per row of candle_blocks
	candleBytes = 24 // a saved candle: start, close and last, 8 bytes each
)

// blockOf is the row of candle_blocks that holds a candle of an interval of
// length d: a block is blockLen intervals, counted from the unix epoch.
func blockOf(start int64, d time.Duration) int64 {
	span := blockLen * int64(d)
	b := start / span
	if start%span < 0 {
		b-- // round down before 1970 too
	}
	return b
}

// packCandles is the saved form of candles: each one as three little-endian
// 8-byte values, start, close and last.
func packCandles(cs []candle) []byte {
	out := make([]byte, len(cs)*candleBytes)
	for i, c := range cs {
		o := out[i*candleBytes:]
		binary.LittleEndian.PutUint64(o, uint64(c.start))
		binary.LittleEndian.PutUint64(o[8:], math.Float64bits(c.close))
		binary.LittleEndian.PutUint64(o[16:], uint64(c.last))
	}
	return out
}

// unpackTail reads the newest keep candles of a series from its rows (oldest
// first) into a slice of exactly that size. It reports whether older
// candles were left out.
func unpackTail(rows [][]byte, keep int) (cs []candle, cut bool, err error) {
	total := 0
	for _, r := range rows {
		if len(r)%candleBytes != 0 {
			return nil, false, fmt.Errorf("a row of %d bytes is not whole candles", len(r))
		}
		total += len(r) / candleBytes
	}
	n := min(total, keep)
	cs = make([]candle, n)
	skip, i := total-n, 0
	for _, r := range rows {
		for o := 0; o < len(r); o += candleBytes {
			if skip > 0 {
				skip--
				continue
			}
			cs[i] = candle{
				start: int64(binary.LittleEndian.Uint64(r[o:])),
				close: math.Float64frombits(binary.LittleEndian.Uint64(r[o+8:])),
				last:  int64(binary.LittleEndian.Uint64(r[o+16:])),
			}
			i++
		}
	}
	return cs, total > n, nil
}

// loadCandles calls each with the saved rows of every series of the given
// symbols, oldest first.
func (r *repository) loadCandles(ctx context.Context, symbols []string, each func(symbol, interval string, rows [][]byte) error) error {
	stmt, err := r.db.PrepareContext(ctx, `SELECT interval, candles FROM candle_blocks WHERE symbol = ? ORDER BY interval, block`)
	if err != nil {
		return err
	}
	defer func() { _ = stmt.Close() }()
	for _, sym := range symbols {
		if err := loadSeriesRows(ctx, stmt, sym, each); err != nil {
			return fmt.Errorf("candles of %s: %w", sym, err)
		}
	}
	return nil
}

func loadSeriesRows(ctx context.Context, stmt *sql.Stmt, sym string, each func(symbol, interval string, rows [][]byte) error) error {
	rows, err := stmt.QueryContext(ctx, sym)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	var interval string
	var blobs [][]byte
	for rows.Next() {
		var iv string
		var blob []byte
		if err := rows.Scan(&iv, &blob); err != nil {
			return err
		}
		if iv != interval && len(blobs) > 0 {
			if err := each(sym, interval, blobs); err != nil {
				return err
			}
			blobs = nil
		}
		interval = iv
		blobs = append(blobs, blob)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(blobs) > 0 {
		return each(sym, interval, blobs)
	}
	return nil
}

// convertCandles moves the candles of symbols from the table older versions
// saved them in, one row per candle, into blocks, and drops that table. Only
// the series in keep move; Load cuts them to what they keep. It reports
// whether there was such a table.
func (r *repository) convertCandles(ctx context.Context, symbols []string, keep map[string]map[string]int) (_ bool, err error) {
	var tables, lastCol int
	if err := r.db.QueryRowContext(ctx, `SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = 'candles'`).Scan(&tables); err != nil || tables == 0 {
		return false, err
	}
	if err := r.db.QueryRowContext(ctx, `SELECT count(*) FROM pragma_table_info('candles') WHERE name = 'last'`).Scan(&lastCol); err != nil {
		return false, err
	}
	last := "0" // very old tables have no last column
	if lastCol > 0 {
		last = "last"
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()
	read, err := tx.PrepareContext(ctx, `SELECT interval, start, close, `+last+` FROM candles WHERE symbol = ? ORDER BY interval, start`)
	if err != nil {
		return false, err
	}
	defer func() { _ = read.Close() }()
	w := &blockWriter{tx: tx}
	defer w.close()
	for _, sym := range symbols {
		if err := convertSymbol(ctx, read, w, sym, keep[sym]); err != nil {
			return false, fmt.Errorf("convert candles of %s: %w", sym, err)
		}
	}
	if _, err := tx.ExecContext(ctx, `DROP TABLE candles`); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

func convertSymbol(ctx context.Context, read *sql.Stmt, w *blockWriter, sym string, keep map[string]int) error {
	rows, err := read.QueryContext(ctx, sym)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	series := map[string][]candle{}
	for rows.Next() {
		var interval string
		var c candle
		if err := rows.Scan(&interval, &c.start, &c.close, &c.last); err != nil {
			return err
		}
		if keep[interval] > 0 {
			series[interval] = append(series[interval], c)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for interval, cs := range series {
		d, _ := condition.IntervalDuration(interval)
		if err := w.writeAll(ctx, sym, interval, d, cs); err != nil {
			return err
		}
	}
	return nil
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
	symStmt, err := tx.PrepareContext(ctx, `INSERT INTO symbol_state (symbol, state) VALUES (?, ?)
		ON CONFLICT (symbol) DO UPDATE SET state = excluded.state`)
	if err != nil {
		return err
	}
	defer func() { _ = symStmt.Close() }()
	w := &blockWriter{tx: tx}
	defer w.close()
	// Deletes first: a symbol dropped and made again in the batch is saved
	// again below.
	for _, d := range b.dropped {
		if err := w.exec(ctx, deleteSymbol, d.name); err != nil {
			return err
		}
		if d.last == nil {
			_, err = tx.ExecContext(ctx, `DELETE FROM symbol_state WHERE symbol = ?`, d.name)
		} else {
			err = saveState(ctx, symStmt, d.name, symbolState{Time: unixNano(d.last.time), Minute: unixNano(d.last.minute), NoPrice: true})
		}
		if err != nil {
			return err
		}
	}
	for _, sk := range b.series {
		if err := w.exec(ctx, deleteSeries, sk.symbol, sk.interval); err != nil {
			return err
		}
	}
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
	for _, s := range b.symbols {
		if s.dropped {
			continue
		}
		st := symbolState{Price: s.price, Time: unixNano(s.time), Minute: unixNano(s.minute), NoPrice: !s.ticked && !s.time.IsZero(),
			Ready: map[string][]string{}}
		for interval, sr := range s.series {
			if keys := sr.readyKeys(); len(keys) > 0 {
				st.Ready[interval] = keys
			}
			if sr.open != nil {
				if st.Open == nil {
					st.Open = map[string]savedCandle{}
				}
				st.Open[interval] = savedCandle{Start: sr.open.start, Close: sr.open.close, Last: sr.open.last}
			}
			if sr.warmed > 0 {
				if st.Warmed == nil {
					st.Warmed = map[string]int{}
				}
				st.Warmed[interval] = sr.warmed
			}
			if err := w.save(ctx, s.name, sr); err != nil {
				return err
			}
		}
		if err := saveState(ctx, symStmt, s.name, st); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func saveState(ctx context.Context, stmt *sql.Stmt, name string, st symbolState) error {
	raw, err := json.Marshal(st)
	if err != nil {
		return err
	}
	_, err = stmt.ExecContext(ctx, name, string(raw))
	return err
}

// vacuum gives the free pages back to the file system and cuts the WAL.
func (r *repository) vacuum(ctx context.Context) error {
	if _, err := r.db.ExecContext(ctx, `PRAGMA incremental_vacuum`); err != nil {
		return err
	}
	_, err := r.db.ExecContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`)
	return err
}

// blockWriter writes candle_blocks in one transaction. It prepares each
// statement on first use.
type blockWriter struct {
	tx    *sql.Tx
	stmts [len(blockSQL)]*sql.Stmt
}

const (
	putBlock = iota
	deleteBlocksBefore
	deleteSeries
	deleteSymbol
)

var blockSQL = [...]string{
	putBlock: `INSERT INTO candle_blocks (symbol, interval, block, candles) VALUES (?, ?, ?, ?)
		ON CONFLICT (symbol, interval, block) DO UPDATE SET candles = excluded.candles`,
	deleteBlocksBefore: `DELETE FROM candle_blocks WHERE symbol = ? AND interval = ? AND block < ?`,
	deleteSeries:       `DELETE FROM candle_blocks WHERE symbol = ? AND interval = ?`,
	deleteSymbol:       `DELETE FROM candle_blocks WHERE symbol = ?`,
}

func (w *blockWriter) exec(ctx context.Context, q int, args ...any) error {
	if w.stmts[q] == nil {
		stmt, err := w.tx.PrepareContext(ctx, blockSQL[q])
		if err != nil {
			return err
		}
		w.stmts[q] = stmt
	}
	_, err := w.stmts[q].ExecContext(ctx, args...)
	return err
}

func (w *blockWriter) close() {
	for _, stmt := range w.stmts {
		if stmt != nil {
			_ = stmt.Close()
		}
	}
}

// save writes what changed in a series since the last commit: all of it
// after a warm-up; else each block with a new or changed candle and, after a
// trim, the first kept block, with the blocks before it deleted.
func (w *blockWriter) save(ctx context.Context, sym string, sr *series) error {
	if sr.rewrite {
		if err := w.exec(ctx, deleteSeries, sym, sr.interval); err != nil {
			return err
		}
		return w.writeAll(ctx, sym, sr.interval, sr.d, sr.closed)
	}
	var blocks []int64
	for _, c := range sr.added {
		blocks = append(blocks, blockOf(c.start, sr.d))
	}
	if sr.trimmed && len(sr.closed) > 0 {
		first := blockOf(sr.closed[0].start, sr.d)
		if err := w.exec(ctx, deleteBlocksBefore, sym, sr.interval, first); err != nil {
			return err
		}
		blocks = append(blocks, first)
	}
	slices.Sort(blocks)
	for _, blk := range slices.Compact(blocks) {
		run := blockRun(sr.closed, blk, sr.d)
		if len(run) == 0 {
			continue // before the first kept block: deleted above
		}
		if err := w.exec(ctx, putBlock, sym, sr.interval, blk, packCandles(run)); err != nil {
			return err
		}
	}
	return nil
}

// writeAll writes candles (oldest first) as whole blocks.
func (w *blockWriter) writeAll(ctx context.Context, sym, interval string, d time.Duration, cs []candle) error {
	for len(cs) > 0 {
		blk := blockOf(cs[0].start, d)
		n := 1
		for n < len(cs) && blockOf(cs[n].start, d) == blk {
			n++
		}
		if err := w.exec(ctx, putBlock, sym, interval, blk, packCandles(cs[:n])); err != nil {
			return err
		}
		cs = cs[n:]
	}
	return nil
}

// blockRun is the part of candles (oldest first) that falls in block blk.
func blockRun(cs []candle, blk int64, d time.Duration) []candle {
	from := blk * blockLen * int64(d)
	to := from + blockLen*int64(d)
	byStart := func(c candle, t int64) int { return cmp.Compare(c.start, t) }
	i, _ := slices.BinarySearchFunc(cs, from, byStart)
	j, _ := slices.BinarySearchFunc(cs[i:], to, byStart)
	return cs[i : i+j]
}
