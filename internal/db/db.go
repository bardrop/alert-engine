// Package db opens the SQLite database and applies the schema.
package db

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	_ "modernc.org/sqlite" // pure-Go driver, no CGO
)

//go:embed schema.sql
var schema string

// Open opens (or creates) the database at path in WAL mode and applies the
// schema. synchronous=FULL syncs the WAL on every commit, so a committed
// batch survives kill -9 and a VM stop alike. The engine commits once per
// batch, so this costs one sync per batch, not per tick.
//
// A new database gets auto_vacuum=INCREMENTAL, so PRAGMA incremental_vacuum
// can give the pages of deleted rows back and the file shrinks, and 8 KiB
// pages, so a row of 64 candles (1.5 KiB) fits in its page: with 4 KiB pages
// it spills to an overflow page, and the file is 3 times bigger. An older
// file gets both from Rebuild. After a checkpoint the WAL file is cut back to
// journal_size_limit.
//
// One connection serializes all access: the engine is the only heavy writer,
// and SQLite allows one writer at a time anyway.
func Open(path string) (*sql.DB, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create db dir: %w", err)
	}
	dsn := "file:" + path +
		"?_pragma=journal_size_limit(67108864)" +
		"&_synchronous=FULL" +
		"&_busy_timeout=5000" +
		"&_foreign_keys=1" +
		"&_txlock=immediate"
	conn, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	conn.SetMaxOpenConns(1)
	// A new file takes the page size, then auto-vacuum (which fixes the page
	// size), before its first page is written, and the switch to WAL writes
	// it: the driver's DSN keys cannot run them in this order. All three stay
	// in the file. An older file keeps its own settings until Rebuild.
	for _, q := range []string{
		`PRAGMA page_size = ` + strconv.Itoa(pageSize),
		`PRAGMA auto_vacuum = INCREMENTAL`,
		`PRAGMA journal_mode = WAL`,
		schema,
	} {
		if _, err := conn.Exec(q); err != nil {
			_ = conn.Close()
			return nil, fmt.Errorf("set up %s: %w", path, err)
		}
	}
	return conn, nil
}

const (
	pageSize    = 8192
	incremental = 2 // PRAGMA auto_vacuum
)

// vacuumStatement is the statement that rebuilds the file.
var vacuumStatement = `VACUUM`

// Rebuild gives a file made by an older version the settings Open gives a new
// one: 8 KiB pages and incremental auto-vacuum. Only VACUUM can change them,
// and the page size cannot change in WAL mode, so it leaves WAL mode while it
// runs. It does nothing if the settings are already there. Call it while
// nothing else uses the database.
func Rebuild(ctx context.Context, conn *sql.DB) error {
	c, err := conn.Conn(ctx) // one connection for all the steps
	if err != nil {
		return err
	}
	defer func() { _ = c.Close() }()
	var page, vacuum int
	if err := c.QueryRowContext(ctx, `PRAGMA page_size`).Scan(&page); err != nil {
		return err
	}
	if err := c.QueryRowContext(ctx, `PRAGMA auto_vacuum`).Scan(&vacuum); err != nil {
		return err
	}
	if page == pageSize && vacuum == incremental {
		return nil
	}
	if _, err := c.ExecContext(ctx, `PRAGMA journal_mode = DELETE`); err != nil {
		return fmt.Errorf("PRAGMA journal_mode = DELETE: %w", err)
	}
	for _, q := range []string{
		`PRAGMA page_size = ` + strconv.Itoa(pageSize),
		`PRAGMA auto_vacuum = INCREMENTAL`,
		vacuumStatement,
	} {
		if _, err = c.ExecContext(ctx, q); err != nil {
			err = fmt.Errorf("%s: %w", q, err)
			break
		}
	}
	// Back to WAL even if a step failed: the file stays in use.
	if _, werr := c.ExecContext(context.WithoutCancel(ctx), `PRAGMA journal_mode = WAL`); werr != nil {
		return errors.Join(err, fmt.Errorf("PRAGMA journal_mode = WAL: %w", werr))
	}
	return err
}
