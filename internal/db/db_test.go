package db

import (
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
