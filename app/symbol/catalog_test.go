package symbol

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// fakeFetch returns lists[0], lists[1], ... on each call; an empty list
// stands for a failed fetch. It counts the calls.
type fakeFetch struct {
	lists [][]string
	calls atomic.Int32
}

func (f *fakeFetch) fetch(context.Context) ([]string, error) {
	i := int(f.calls.Add(1)) - 1
	if l := f.lists[min(i, len(f.lists)-1)]; len(l) > 0 {
		return l, nil
	}
	return nil, errors.New("twelvedata /stocks: 502 Bad Gateway")
}

// logBuffer collects log lines from any goroutine.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// putCopy writes a disk copy that was saved at time at.
func putCopy(t *testing.T, path, content string, at time.Time) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, at, at); err != nil {
		t.Fatal(err)
	}
}

// run starts c.Run and stops it when the test ends.
func run(t *testing.T, c *Catalog) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run = %v, want nil", err)
		}
	})
}

func wantKnown(t *testing.T, c *Catalog, symbols ...string) {
	t.Helper()
	for _, s := range symbols {
		if err := c.Check(s); err != nil {
			t.Errorf("Check(%q) = %v, want nil", s, err)
		}
	}
}

func wantUnknown(t *testing.T, c *Catalog, symbols ...string) {
	t.Helper()
	for _, s := range symbols {
		if err := c.Check(s); err == nil || errors.Is(err, ErrNotLoaded) {
			t.Errorf("Check(%q) = %v, want an unknown symbol", s, err)
		}
	}
}

// A kill -9 restart must not wait for Twelve Data: the disk copy is loaded
// before NewCatalog returns, and the next fetch is a day after the copy's.
func TestCatalogLoadsItsDiskCopy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "symbols.txt")
		putCopy(t, path, "AAPL\nETH/USD\n", time.Now().Add(-time.Hour))
		f := &fakeFetch{lists: [][]string{{"AAPL", "MSFT"}}}
		c := NewCatalog(path, f.fetch, slog.New(slog.DiscardHandler))
		wantKnown(t, c, "AAPL", "ETH/USD")
		if err := c.Check("eth/usd"); err == nil || err.Error() != `"eth/usd" is not a symbol; use "ETH/USD"` {
			t.Errorf("Check(eth/usd) = %v", err)
		}

		run(t, c)
		time.Sleep(23*time.Hour - time.Second)
		synctest.Wait()
		if n := f.calls.Load(); n != 0 {
			t.Fatalf("fetched %d times within a day of the copy", n)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if n := f.calls.Load(); n != 1 {
			t.Fatalf("fetched %d times a day after the copy, want 1", n)
		}
		wantKnown(t, c, "MSFT")
		wantUnknown(t, c, "ETH/USD")
		if got := copyText(t, path); got != "AAPL\nMSFT\n" {
			t.Errorf("disk copy = %q, want the new list", got)
		}
	})
}

func TestCatalogFetchesWhenThereIsNoCopy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "symbols.txt")
		f := &fakeFetch{lists: [][]string{{"eth/usd", "ETH/USD", "AAPL", "AAPL", "0xBTC/USD"}}}
		c := NewCatalog(path, f.fetch, slog.New(slog.DiscardHandler))
		if err := c.Check("AAPL"); !errors.Is(err, ErrNotLoaded) {
			t.Fatalf("Check before any list = %v, want ErrNotLoaded", err)
		}

		run(t, c)
		synctest.Wait()
		wantKnown(t, c, "AAPL", "0xBTC/USD")
		// Sorted by lowercase form, one symbol per line, no temp file left.
		if got := copyText(t, path); got != "0xBTC/USD\nAAPL\nETH/USD\neth/usd\n" {
			t.Errorf("disk copy = %q", got)
		}
		if names := dirNames(t, dir); len(names) != 1 {
			t.Errorf("files %v, want only symbols.txt", names)
		}

		// The copy loads at the next boot.
		again := NewCatalog(path, (&fakeFetch{lists: [][]string{nil}}).fetch, slog.New(slog.DiscardHandler))
		wantKnown(t, again, "AAPL", "0xBTC/USD", "eth/usd")
	})
}

func TestCatalogFetchesAtOnceForAnOldCopy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "symbols.txt")
		putCopy(t, path, "AAPL\n", time.Now().Add(-72*time.Hour))
		f := &fakeFetch{lists: [][]string{{"MSFT"}}}
		c := NewCatalog(path, f.fetch, slog.New(slog.DiscardHandler))
		run(t, c)
		synctest.Wait()
		wantKnown(t, c, "MSFT")
	})
}

func TestCatalogIgnoresAnEmptyCopy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "symbols.txt")
		putCopy(t, path, "\n\n", time.Now())
		var logs logBuffer
		c := NewCatalog(path, (&fakeFetch{lists: [][]string{{"AAPL"}}}).fetch, slog.New(slog.NewTextHandler(&logs, nil)))
		if err := c.Check("AAPL"); !errors.Is(err, ErrNotLoaded) {
			t.Fatalf("Check = %v, want ErrNotLoaded", err)
		}
		if !strings.Contains(logs.String(), "holds no symbols") {
			t.Errorf("logs = %s, want the bad copy named", logs.String())
		}
		run(t, c)
		synctest.Wait()
		wantKnown(t, c, "AAPL")
	})
}

// Until the first fetch works, Check says ErrNotLoaded; fetches are tried
// again after 1 min, then 2 min, and so on.
func TestCatalogRetriesTheFirstFetch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeFetch{lists: [][]string{nil, nil, {"AAPL"}}}
		var logs logBuffer
		c := NewCatalog(filepath.Join(t.TempDir(), "symbols.txt"), f.fetch, slog.New(slog.NewTextHandler(&logs, nil)))
		run(t, c)
		synctest.Wait()
		if n := f.calls.Load(); n != 1 {
			t.Fatalf("fetches = %d, want 1", n)
		}
		if err := c.Check("AAPL"); !errors.Is(err, ErrNotLoaded) {
			t.Fatalf("Check after a failed fetch = %v, want ErrNotLoaded", err)
		}
		if !strings.Contains(logs.String(), "502 Bad Gateway") {
			t.Errorf("logs = %s, want the error", logs.String())
		}
		time.Sleep(time.Minute)
		synctest.Wait()
		if n := f.calls.Load(); n != 2 {
			t.Fatalf("fetches after 1 min = %d, want 2", n)
		}
		time.Sleep(2*time.Minute - time.Second)
		synctest.Wait()
		if n := f.calls.Load(); n != 2 {
			t.Fatalf("fetches before the 2 min wait = %d, want 2", n)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		wantKnown(t, c, "AAPL")
	})
}

func TestCatalogKeepsTheOldListWhenARefreshFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "symbols.txt")
		putCopy(t, path, "AAPL\n", time.Now())
		f := &fakeFetch{lists: [][]string{nil, nil, {"MSFT"}}}
		c := NewCatalog(path, f.fetch, slog.New(slog.DiscardHandler))
		run(t, c)
		time.Sleep(24*time.Hour + time.Minute) // a failed refresh, then a failed retry
		synctest.Wait()
		if n := f.calls.Load(); n != 2 {
			t.Fatalf("fetches = %d, want 2", n)
		}
		wantKnown(t, c, "AAPL")
		if got := copyText(t, path); got != "AAPL\n" {
			t.Errorf("disk copy = %q, want the old one", got)
		}
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		wantKnown(t, c, "MSFT")
	})
}

// A fetch that brings no symbols never replaces a list.
func TestCatalogKeepsTheOldListOverAnEmptyFetch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "symbols.txt")
		putCopy(t, path, "AAPL\n", time.Now().Add(-48*time.Hour))
		c := NewCatalog(path, (&fakeFetch{lists: [][]string{{""}}}).fetch, slog.New(slog.DiscardHandler))
		run(t, c)
		synctest.Wait()
		wantKnown(t, c, "AAPL")
		if got := copyText(t, path); got != "AAPL\n" {
			t.Errorf("disk copy = %q, want the old one", got)
		}
	})
}

// A list that can't be saved is still used; the next boot fetches again.
func TestCatalogUsesAListItCannotSave(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs logBuffer
		path := filepath.Join(t.TempDir(), "no such dir", "symbols.txt")
		c := NewCatalog(path, (&fakeFetch{lists: [][]string{{"AAPL"}}}).fetch, slog.New(slog.NewTextHandler(&logs, nil)))
		run(t, c)
		synctest.Wait()
		wantKnown(t, c, "AAPL")
		if !strings.Contains(logs.String(), "could not save") {
			t.Errorf("logs = %s, want the failed save", logs.String())
		}
	})
}

func TestCatalogRunStopsDuringAFetch(t *testing.T) {
	var logs logBuffer
	started := make(chan struct{})
	c := NewCatalog(filepath.Join(t.TempDir(), "symbols.txt"), func(ctx context.Context) ([]string, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	}, slog.New(slog.NewTextHandler(&logs, nil)))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	<-started
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
	if strings.Contains(logs.String(), "level=ERROR") {
		t.Errorf("a shutdown logged an error: %s", logs.String())
	}
}

func copyText(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func dirNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}
