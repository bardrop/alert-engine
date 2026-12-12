package engine

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// savedCandles decodes the saved closed candles of a series, oldest first.
// A row of candle_blocks holds the candles whose start falls in one block of
// 64 intervals, each as three little-endian 8-byte values: start (unix ns),
// close (float64 bits) and last (unix ns, 0 if unknown).
func (h *harness) savedCandles(sym, interval string) []candle {
	h.t.Helper()
	d, _ := time.ParseDuration(map[string]string{"1min": "1m", "5min": "5m"}[interval])
	rows, err := h.conn.Query(`SELECT block, candles FROM candle_blocks WHERE symbol = ? AND interval = ? ORDER BY block`, sym, interval)
	if err != nil {
		h.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var out []candle
	for rows.Next() {
		var block int64
		var blob []byte
		if err := rows.Scan(&block, &blob); err != nil {
			h.t.Fatal(err)
		}
		if len(blob) == 0 || len(blob)%24 != 0 || len(blob) > 64*24 {
			h.t.Fatalf("%s %s block %d: %d bytes, want 1 to 64 candles of 24", sym, interval, block, len(blob))
		}
		for o := 0; o < len(blob); o += 24 {
			c := candle{
				start: int64(binary.LittleEndian.Uint64(blob[o:])),
				close: math.Float64frombits(binary.LittleEndian.Uint64(blob[o+8:])),
				last:  int64(binary.LittleEndian.Uint64(blob[o+16:])),
			}
			if d > 0 && c.start/int64(64*d) != block {
				h.t.Fatalf("%s %s: candle at %v is in block %d, want %d", sym, interval, time.Unix(0, c.start).UTC(), block, c.start/int64(64*d))
			}
			out = append(out, c)
		}
	}
	if err := rows.Err(); err != nil {
		h.t.Fatal(err)
	}
	return out
}

func minuteTicks(sym string, from, n int, price func(i int) float64) []Tick {
	out := make([]Tick, n)
	for i := range n {
		out[i] = Tick{Symbol: sym, Price: price(from + i), Time: t0.Add(time.Duration(from+i) * time.Minute)}
	}
	return out
}

// Closed candles are saved 64 to a row, keyed by the block of their start.
func TestCandlesAreSavedInBlocksOf64(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", sma2Cross10)
	h.mustEval(minuteTicks("EVAL:A", 0, 200, func(i int) float64 { return float64(1 + i) })...)
	got := h.savedCandles("EVAL:A", "1min")
	if len(got) != 199 {
		t.Fatalf("saved %d closed candles, want 199", len(got))
	}
	for i, c := range got {
		start := t0.Truncate(time.Minute).Add(time.Duration(i) * time.Minute)
		last := t0.Add(time.Duration(i) * time.Minute)
		if c.start != start.UnixNano() || c.close != float64(1+i) || c.last != last.UnixNano() {
			t.Fatalf("candle %d = %+v, want start %v close %d last %v", i, c, start, 1+i, last)
		}
	}
}

// Past what a series keeps, the oldest candles go from the saved blocks too:
// whole blocks are deleted and the first kept one is rewritten.
func TestTrimmedCandlesLeaveTheSavedBlocks(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", sma2Cross10)
	price := func(i int) float64 { return float64(1 + i) }
	h.mustEval(minuteTicks("EVAL:A", 0, maxCandles, price)...) // saved: nothing trimmed yet
	h.mustEval(minuteTicks("EVAL:A", maxCandles, 101, price)...)
	got := h.savedCandles("EVAL:A", "1min")
	if len(got) != maxCandles || got[0].close != 101 || got[len(got)-1].close != float64(maxCandles+100) {
		t.Fatalf("saved %d candles from %v to %v, want %d from 101", len(got), got[0].close, got[len(got)-1].close, maxCandles)
	}
	h.restart()
	h.inLoop(func(e *Engine, _ *batch) {
		s := e.symbols["EVAL:A"]
		if n := len(s.series["1min"].closed); n != maxCandles {
			t.Errorf("after a restart 1min holds %d candles, want %d", n, maxCandles)
		}
		if n := len(s.series["5min"].closed); n != (maxCandles+101)/5-1 {
			t.Errorf("after a restart 5min holds %d candles, want %d", n, (maxCandles+101)/5-1)
		}
	})
}

// Blocks are counted from the unix epoch, rounding down, so they keep their
// order before 1970 too.
func TestBlockOfRoundsDown(t *testing.T) {
	span := int64(64 * time.Minute)
	for _, c := range []struct{ start, want int64 }{
		{0, 0}, {span - 1, 0}, {span, 1}, {-1, -1}, {-span, -1}, {-span - 1, -2},
	} {
		if got := blockOf(c.start, time.Minute); got != c.want {
			t.Errorf("blockOf(%d) = %d, want %d", c.start, got, c.want)
		}
	}
}

// A saved row that is not whole candles is reported, not read.
func TestUnpackRejectsPartRows(t *testing.T) {
	if _, _, err := unpackTail([][]byte{make([]byte, 24), make([]byte, 25)}, maxCandles); err == nil {
		t.Fatal("a row of 25 bytes must be an error")
	}
}

// An older version saved one row per candle in a candles table. On boot the
// rows of symbols that rules use move into blocks, the table goes, and the
// file is rebuilt so that it can shrink after drops.
func TestOldCandlesTableIsConverted(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", sma2Cross10) // EVAL:A
	h.shutdown()
	raw, err := sql.Open("sqlite", "file:"+h.path)
	if err != nil {
		t.Fatal(err)
	}
	last := ns("15:01:10")
	for _, q := range []string{
		`PRAGMA auto_vacuum = NONE`, `VACUUM`,
		`CREATE TABLE candles (symbol TEXT NOT NULL, interval TEXT NOT NULL, start INTEGER NOT NULL,
			close REAL NOT NULL, last INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (symbol, interval, start))`,
		`INSERT INTO candles VALUES ('EVAL:A', '1min', ` + itoa(ns("15:00:00")) + `, 5, 0)`,
		`INSERT INTO candles VALUES ('EVAL:A', '1min', ` + itoa(ns("15:01:00")) + `, 5, ` + itoa(last) + `)`,
		`INSERT INTO candles VALUES ('OLD', '1min', ` + itoa(ns("15:00:00")) + `, 1, 0)`,
		`INSERT INTO candles VALUES ('EVAL:A', '3min', ` + itoa(ns("15:00:00")) + `, 1, 0)`, // no series reads it
	} {
		if _, err := raw.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}
	h.boot()

	var tables int
	if err := h.conn.QueryRow(`SELECT count(*) FROM sqlite_master WHERE name = 'candles'`).Scan(&tables); err != nil || tables != 0 {
		t.Fatalf("old candles table still there (%d, %v)", tables, err)
	}
	want := []candle{{start: ns("15:00:00"), close: 5}, {start: ns("15:01:00"), close: 5, last: last}}
	if got := h.savedCandles("EVAL:A", "1min"); !slices.Equal(got, want) {
		t.Fatalf("EVAL:A blocks = %+v, want %+v", got, want)
	}
	if got := h.savedCandles("OLD", "1min"); len(got) != 0 {
		t.Fatalf("OLD blocks = %+v, want none: no rule uses it", got)
	}
	var mode, blocks int
	if err := h.conn.QueryRow(`PRAGMA auto_vacuum`).Scan(&mode); err != nil || mode != 2 {
		t.Fatalf("auto_vacuum = %d (%v), want 2 (incremental) after the rebuild", mode, err)
	}
	if err := h.conn.QueryRow(`SELECT count(*) FROM candle_blocks WHERE interval = '3min'`).Scan(&blocks); err != nil || blocks != 0 {
		t.Fatalf("3min blocks = %d (%v), want none: no series reads them", blocks, err)
	}
	// The indicator reads the converted candles: sma(5, 30) = 17.5 crosses 10.
	h.mustEval(evalTick("EVAL:A", 30, "15:02:10"), evalTick("EVAL:A", 30, "15:03:10"))
	if as := h.alertsOf("u1"); len(as) != 1 || as[0].Values["sma(1min,time_period=2)"] != 17.5 {
		t.Fatalf("alerts = %+v, want one with sma 17.5", as)
	}
	h.restart() // converts once: the second boot has nothing to convert
	if got := h.savedCandles("EVAL:A", "1min"); len(got) != 3 {
		t.Fatalf("after a second boot EVAL:A has %d candles, want 3", len(got))
	}
}

// Very old versions had no last column: their candles convert with last 0.
func TestOldCandlesWithoutLastConvert(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", sma2Cross10)
	h.shutdown()
	raw, err := sql.Open("sqlite", "file:"+h.path)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		`CREATE TABLE candles (symbol TEXT NOT NULL, interval TEXT NOT NULL, start INTEGER NOT NULL,
			close REAL NOT NULL, PRIMARY KEY (symbol, interval, start))`,
		`INSERT INTO candles VALUES ('EVAL:A', '1min', ` + itoa(ns("15:00:00")) + `, 5)`,
	} {
		if _, err := raw.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}
	h.boot()
	if got := h.savedCandles("EVAL:A", "1min"); !slices.Equal(got, []candle{{start: ns("15:00:00"), close: 5}}) {
		t.Fatalf("EVAL:A blocks = %+v", got)
	}
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }

// A warm-up replaces the saved history of the series: blocks it does not
// cover go, and the new candles are split into their blocks.
func TestWarmUpRewritesTheSavedBlocks(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", sma2Cross10)
	history := func(from, n int) []candle {
		out := make([]candle, n)
		for i := range out {
			out[i] = candle{start: t0.Truncate(time.Minute).Add(time.Duration(from+i) * time.Minute).UnixNano(), close: float64(from + i)}
		}
		return out
	}
	for _, want := range [][]candle{history(0, 150), history(300, 100)} {
		if err := h.eng.send(context.Background(), warmUp{symbol: "EVAL:A", interval: "1min", candles: slices.Clone(want)}); err != nil {
			t.Fatal(err)
		}
		h.sync()
		if got := h.savedCandles("EVAL:A", "1min"); !slices.Equal(got, want) {
			t.Fatalf("saved %d candles from %v, want %d from %v", len(got), got[0].start, len(want), want[0].start)
		}
	}
}

// A file that cannot be rebuilt (say, no room for VACUUM's copy) keeps its
// old settings: the engine says so and starts, instead of failing every boot.
func TestFailedRebuildDoesNotStopTheBoot(t *testing.T) {
	h := newHarness(t, func(e *Engine) {
		e.rebuild = func(context.Context, *sql.DB) error { return errors.New("VACUUM: database or disk is full") }
	})
	if log := h.logs.String(); !strings.Contains(log, "could not rebuild the database file") || !strings.Contains(log, "disk is full") {
		t.Errorf("log = %s, want a warning that names the failure", log)
	}
}
