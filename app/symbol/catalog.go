package symbol

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"
)

// ErrNotLoaded means no list is loaded yet: the first fetch is still running
// or failing. Ask again after RetryAfter.
var ErrNotLoaded = errors.New("the list of Twelve Data symbols is not loaded yet")

// RetryAfter is how long to wait before asking again while no list is loaded.
// The first fetch takes about a minute.
const RetryAfter = 30 * time.Second

const (
	refreshEvery = 24 * time.Hour
	firstRetry   = time.Minute // the wait after a failed fetch; it doubles up to maxRetry
	maxRetry     = time.Hour
)

// Catalog holds the list of symbols Twelve Data can price or stream. It loads
// its disk copy at boot, fetches a fresh list once a day and swaps it in
// whole. A failed fetch keeps the old list. It is safe for concurrent use.
type Catalog struct {
	path  string
	fetch func(context.Context) ([]string, error)
	log   *slog.Logger

	list    atomic.Pointer[List] // nil until a list is loaded
	fetched time.Time            // when the list was fetched; only Run uses it after NewCatalog
}

// NewCatalog returns a Catalog that keeps its disk copy at path and gets
// fresh lists from fetch. It loads the copy now, so a restart can check
// symbols at once; a missing or bad copy is logged and left to Run.
func NewCatalog(path string, fetch func(context.Context) ([]string, error), log *slog.Logger) *Catalog {
	c := &Catalog{path: path, fetch: fetch, log: log}
	l, saved, err := readCopy(path)
	if err != nil {
		log.Warn("symbol list: no usable disk copy; fetching one, and until then rules on market symbols get 503", "path", path, "err", err)
		return c
	}
	c.list.Store(l)
	c.fetched = saved
	log.Info("symbol list: loaded the disk copy", "path", path, "symbols", l.Len(), "saved", saved.UTC())
	return c
}

// Check returns nil if Twelve Data knows sym, ErrNotLoaded if no list is
// loaded yet, and otherwise an error that says how to fix sym.
func (c *Catalog) Check(sym string) error {
	l := c.list.Load()
	if l == nil {
		return ErrNotLoaded
	}
	return l.Check(sym)
}

// Run fetches a list at once if there is none or it is a day old, then once
// a day. After a failed fetch it tries again in 1 min, then 2, 4 and so on up
// to an hour. It returns nil when ctx ends.
func (c *Catalog) Run(ctx context.Context) error {
	wait := min(time.Until(c.fetched.Add(refreshEvery)), refreshEvery) // a future time on the copy is a clock error
	retry := firstRetry
	for {
		if wait > 0 {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(wait):
			}
		}
		err := c.refresh(ctx)
		switch {
		case ctx.Err() != nil:
			return nil
		case err == nil:
			wait, retry = refreshEvery, firstRetry
			continue
		case c.list.Load() == nil:
			c.log.Error("symbol list: fetch failed; rules on market symbols get 503 until one works", "err", err, "retry_in", retry.String())
		default:
			c.log.Error("symbol list: refresh failed; keeping the old list", "err", err, "retry_in", retry.String())
		}
		wait, retry = retry, min(2*retry, maxRetry)
	}
}

// refresh fetches a list, swaps it in and saves it. A list that can't be
// saved is still used.
func (c *Catalog) refresh(ctx context.Context) error {
	start := time.Now()
	symbols, err := c.fetch(ctx)
	if err != nil {
		return err
	}
	l := NewList(symbols)
	if l.Len() == 0 {
		return errors.New("the fetch returned no symbols")
	}
	c.list.Store(l)
	c.fetched = time.Now()
	c.log.Info("symbol list: fetched", "symbols", l.Len(), "took", time.Since(start).String())
	if err := writeCopy(c.path, l); err != nil {
		c.log.Error("symbol list: could not save the disk copy; the next boot fetches again", "path", c.path, "err", err)
	}
	return nil
}
