package rule

import (
	"context"
	"sync"
)

// Readers counts the rules that read each symbol, for a worker that fetches
// data by symbol (daily, news). A fetch started with Fetch stops as soon as
// no rule reads its symbol, so no credit goes on data no rule needs. It is
// safe for concurrent use; the zero value is empty and ready. A worker
// fetches a symbol once at a time: a pass does each symbol once.
type Readers struct {
	mu    sync.Mutex
	count map[string]int
	stop  map[string]*fetch // the fetch in flight, by symbol
}

type fetch struct{ cancel context.CancelFunc }

// Add counts r on each of its symbols. Call it once per rule.
func (rs *Readers) Add(r Rule) {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	if rs.count == nil {
		rs.count = map[string]int{}
	}
	for _, s := range r.Symbols {
		rs.count[s]++
	}
}

// Remove uncounts r. The fetch of a symbol no rule reads any more stops.
func (rs *Readers) Remove(r Rule) {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	for _, s := range r.Symbols {
		if rs.count[s]--; rs.count[s] > 0 {
			continue
		}
		delete(rs.count, s)
		if f := rs.stop[s]; f != nil {
			f.cancel()
			delete(rs.stop, s)
		}
	}
}

// Fetch starts a fetch of symbol's data. Its context ends when no rule reads
// symbol any more, or when done is called; call done when the fetch is over.
// ok is false, and there is nothing to fetch, if no rule reads symbol now.
func (rs *Readers) Fetch(ctx context.Context, symbol string) (_ context.Context, done func(), ok bool) {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	if rs.count[symbol] <= 0 {
		return nil, func() {}, false
	}
	fctx, cancel := context.WithCancel(ctx)
	f := &fetch{cancel: cancel}
	if rs.stop == nil {
		rs.stop = map[string]*fetch{}
	}
	rs.stop[symbol] = f
	return fctx, func() {
		rs.mu.Lock()
		if rs.stop[symbol] == f {
			delete(rs.stop, symbol)
		}
		rs.mu.Unlock()
		cancel()
	}, true
}
