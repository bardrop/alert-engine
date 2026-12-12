package market

import (
	"context"
	"sync"
	"time"
)

// CacheTTL is how long a cached response is used.
const CacheTTL = 10 * time.Minute

// cacheSize is how many responses a Cache holds.
const cacheSize = 2000

// cacheBytes caps the bytes of the responses a Cache holds: an indicator
// response can be 100 KB, so 2,000 of them would take 200 MB.
const cacheBytes = 64 << 20

// Cache holds successful responses for CacheTTL, and the requests in flight.
// Clients that share one never pay twice for the same request: they reuse a
// fresh response and join a request in flight. Share it only among clients of
// one base URL: keys hold the path and query alone. It is safe for concurrent use.
type Cache struct {
	mu       sync.Mutex
	entries  map[string]entry   // by path and query, without the API key
	flights  map[string]*flight // requests in flight, by the same key
	bytes    int                // the bytes of the bodies in entries
	maxBytes int                // at most this many: cacheBytes
}

// entry is a cached response body and the time its request was sent.
type entry struct {
	body []byte
	sent time.Time
}

// flight is a request in flight, shared by its callers. It waits for a credit
// only while a caller waits for it: when the last one leaves, ctx ends, so it
// stops and spends nothing, and a later caller starts a new flight. Once its
// credit is spent, it finishes and fills the cache, whoever is left.
type flight struct {
	ctx     context.Context
	stop    context.CancelFunc
	waiters int           // guarded by Cache.mu
	done    chan struct{} // closed once e or err is set
	e       entry
	err     error
}

// NewCache returns an empty Cache.
func NewCache() *Cache {
	return &Cache{entries: make(map[string]entry), flights: make(map[string]*flight), maxBytes: cacheBytes}
}

// join returns the fresh cached response for key, if there is one. Else it
// counts the caller in on the request in flight for key, and reports whether
// that request is new: then the caller must run it and land it.
func (c *Cache) join(key string) (e entry, f *flight, isNew bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.fresh(key); ok {
		return e, nil, false
	}
	if f := c.flights[key]; f != nil && f.ctx.Err() == nil {
		f.waiters++
		return entry{}, f, false
	}
	ctx, stop := context.WithCancel(context.Background())
	f = &flight{ctx: ctx, stop: stop, waiters: 1, done: make(chan struct{})}
	c.flights[key] = f
	return entry{}, f, true
}

// leave counts a caller out of f. When the last one leaves, f stops waiting
// for a credit.
func (c *Cache) leave(f *flight) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if f.waiters--; f.waiters == 0 {
		f.stop()
	}
}

// land ends f with its result: it caches a success and wakes the callers.
func (c *Cache) land(key string, f *flight, e entry, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err == nil {
		c.put(key, e)
	}
	if c.flights[key] == f { // else a new flight replaced a stopped one
		delete(c.flights, key)
	}
	f.e, f.err = e, err
	close(f.done)
	f.stop()
}

// fresh returns the cached response for key if it is younger than CacheTTL.
// The caller holds c.mu.
func (c *Cache) fresh(key string) (entry, bool) {
	e, ok := c.entries[key]
	if !ok || time.Since(e.sent) >= CacheTTL {
		return entry{}, false
	}
	return e, true
}

// put caches a response. When the cache is full (cacheSize responses, or
// maxBytes of bodies), it drops the expired entries, then the oldest ones
// until e fits. A body bigger than maxBytes is not kept. The caller holds c.mu.
func (c *Cache) put(key string, e entry) {
	c.remove(key)
	if len(e.body) > c.maxBytes {
		return
	}
	full := func() bool { return len(c.entries) >= cacheSize || c.bytes+len(e.body) > c.maxBytes }
	if full() {
		for k, old := range c.entries {
			if time.Since(old.sent) >= CacheTTL {
				c.remove(k)
			}
		}
	}
	for full() && len(c.entries) > 0 {
		c.remove(c.oldest())
	}
	c.entries[key] = e
	c.bytes += len(e.body)
}

// remove drops the entry for key, if there is one. The caller holds c.mu.
func (c *Cache) remove(key string) {
	if old, ok := c.entries[key]; ok {
		c.bytes -= len(old.body)
		delete(c.entries, key)
	}
}

// oldest returns the key of the entry sent first. The caller holds c.mu.
func (c *Cache) oldest() string {
	var key string
	var sent time.Time
	for k, e := range c.entries {
		if key == "" || e.sent.Before(sent) {
			key, sent = k, e.sent
		}
	}
	return key
}
