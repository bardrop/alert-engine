package db

import (
	"context"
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
		for _, table := range []string{"rules", "alerts", "rule_state", "symbol_state", "candle_blocks"} {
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

// A new database frees the pages of deleted rows on PRAGMA incremental_vacuum,
// so the file shrinks after the engine drops symbols. Its pages are 8 KiB, so
// a block of 64 candles fits in its page.
func TestOpenTurnsOnIncrementalAutoVacuum(t *testing.T) {
	conn, err := Open(filepath.Join(t.TempDir(), "engine.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	checkSettings(t, conn)
}

func checkSettings(t *testing.T, conn *sql.DB) {
	t.Helper()
	var vacuum, page int
	var journal string
	if err := conn.QueryRow(`PRAGMA auto_vacuum`).Scan(&vacuum); err != nil || vacuum != 2 {
		t.Fatalf("auto_vacuum = %d (%v), want 2 (incremental)", vacuum, err)
	}
	if err := conn.QueryRow(`PRAGMA page_size`).Scan(&page); err != nil || page != 8192 {
		t.Fatalf("page_size = %d (%v), want 8192", page, err)
	}
	if err := conn.QueryRow(`PRAGMA journal_mode`).Scan(&journal); err != nil || journal != "wal" {
		t.Fatalf("journal_mode = %q (%v), want wal", journal, err)
	}
}

// A file made by an older version has 4 KiB pages and no auto-vacuum. Open
// works on it, and Rebuild gives it the new settings for good and keeps its
// rows.
func TestRebuildGivesAnOldFileTheNewSettings(t *testing.T) {
	path := filepath.Join(t.TempDir(), "engine.db")
	old, err := sql.Open("sqlite", "file:"+path+"?_pragma=page_size(4096)&_pragma=journal_mode(WAL)")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := old.Exec(`CREATE TABLE kept (id TEXT PRIMARY KEY); INSERT INTO kept VALUES ('r1')`); err != nil {
		t.Fatal(err)
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	conn, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	plain, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	if err := Rebuild(context.Background(), plain); err != nil {
		t.Fatal(err)
	}
	if err := plain.Close(); err != nil {
		t.Fatal(err)
	}
	conn, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	checkSettings(t, conn)
	var id string
	if err := conn.QueryRow(`SELECT id FROM kept`).Scan(&id); err != nil || id != "r1" {
		t.Fatalf("rows after the rebuild: %q, %v", id, err)
	}
}

// A rebuild that fails (VACUUM needs room for a copy of the file) leaves the
// file in WAL mode: the engine goes on running on it.
func TestFailedRebuildKeepsWAL(t *testing.T) {
	path := filepath.Join(t.TempDir(), "engine.db")
	old, err := sql.Open("sqlite", "file:"+path+"?_pragma=page_size(4096)&_pragma=journal_mode(WAL)")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := old.Exec(`CREATE TABLE kept (id TEXT PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	defer func(v string) { vacuumStatement = v }(vacuumStatement)
	vacuumStatement = "VACUUM nowhere" // no such schema: the VACUUM step fails
	conn, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if err := Rebuild(context.Background(), conn); err == nil {
		t.Fatal("Rebuild worked; want the VACUUM step to fail")
	}
	var mode string
	if err := conn.QueryRow(`PRAGMA journal_mode`).Scan(&mode); err != nil || mode != "wal" {
		t.Errorf("journal_mode = %q, %v; want wal", mode, err)
	}
}
