// Package db opens the SQLite database and applies the schema.
package db

import (
	"database/sql"
	_ "embed"
	"fmt"
	"os"
	"path/filepath"

	_ "modernc.org/sqlite" // pure-Go driver, no CGO
)

//go:embed schema.sql
var schema string

// Open opens (or creates) the database at path in WAL mode and applies the
// schema. synchronous=FULL syncs the WAL on every commit, so a committed
// batch survives kill -9 and a VM stop alike. The engine commits once per
// batch, so this costs one sync per batch, not per tick.
//
// One connection serializes all access: the engine is the only heavy writer,
// and SQLite allows one writer at a time anyway.
func Open(path string) (*sql.DB, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create db dir: %w", err)
	}
	dsn := "file:" + path +
		"?_pragma=journal_mode(WAL)" +
		"&_pragma=synchronous(FULL)" +
		"&_pragma=busy_timeout(5000)" +
		"&_pragma=foreign_keys(on)" +
		"&_txlock=immediate"
	conn, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	conn.SetMaxOpenConns(1)
	if _, err := conn.Exec(schema); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("apply schema: %w", err)
	}
	if err := addCandleLast(conn); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("add candles.last: %w", err)
	}
	return conn, nil
}

// addCandleLast adds candles.last to a database made before it existed. Its
// old rows read 0: the time that set their close is unknown.
func addCandleLast(conn *sql.DB) error {
	var n int
	if err := conn.QueryRow(`SELECT count(*) FROM pragma_table_info('candles') WHERE name = 'last'`).Scan(&n); err != nil {
		return err
	}
	if n > 0 {
		return nil
	}
	_, err := conn.Exec(`ALTER TABLE candles ADD COLUMN last INTEGER NOT NULL DEFAULT 0`)
	return err
}
