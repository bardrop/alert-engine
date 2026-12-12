package db

import (
	"database/sql"
	"path/filepath"
	"testing"
)

func TestOpenCreatesSchemaIdempotently(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sub", "engine.db")
	for i := range 2 { // second open must not fail on existing tables
		conn, err := Open(path)
		if err != nil {
			t.Fatalf("open #%d: %v", i, err)
		}
		for _, table := range []string{"rules", "alerts", "rule_state", "symbol_state", "candles"} {
			var n int
			if err := conn.QueryRow(`SELECT count(*) FROM sqlite_master WHERE type='table' AND name=?`, table).Scan(&n); err != nil || n != 1 {
				t.Fatalf("table %s: n=%d err=%v", table, n, err)
			}
		}
		var mode string
		if err := conn.QueryRow(`PRAGMA journal_mode`).Scan(&mode); err != nil || mode != "wal" {
			t.Fatalf("journal_mode = %q (%v), want wal", mode, err)
		}
		if err := conn.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// A database made before candles had a last column gets it on open, and its
// old rows read as unknown (0).
func TestOpenAddsCandleLastToOldDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "engine.db")
	old, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := old.Exec(`CREATE TABLE candles (symbol TEXT NOT NULL, interval TEXT NOT NULL,
		start INTEGER NOT NULL, close REAL NOT NULL, PRIMARY KEY (symbol, interval, start));
		INSERT INTO candles VALUES ('A', '1min', 1, 2.5)`); err != nil {
		t.Fatal(err)
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	for i := range 2 { // the second open must not add it again
		conn, err := Open(path)
		if err != nil {
			t.Fatalf("open #%d: %v", i, err)
		}
		var last int64
		if err := conn.QueryRow(`SELECT last FROM candles WHERE symbol = 'A'`).Scan(&last); err != nil || last != 0 {
			t.Fatalf("open #%d: last = %d (%v), want 0", i, last, err)
		}
		if err := conn.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
