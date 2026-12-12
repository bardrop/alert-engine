package market

import (
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
)

// CacheTTL is how long a cached response is used.
const CacheTTL = 10 * time.Minute

// cacheSize is how many responses a Cache holds.
const cacheSize = 2000

// Cache holds successful responses for CacheTTL, and the requests in flight.
// Clients that share one never pay twice for the same request: they join a
// request in flight and reuse a fresh response. Share it only among clients of
// one base URL: keys hold the path and query alone. It is safe for concurrent use.
type Cache struct {
	calls singleflight.Group // requests in flight, by key

	mu      sync.Mutex
	entries map[string]entry // by path and query, without the API key
}

// entry is a cached response body and the time its request was sent.
type entry struct {
	body []byte
	sent time.Time
}

// NewCache returns an empty Cache.
func NewCache() *Cache {
	return &Cache{entries: make(map[string]entry)}
}

// lookup returns the cached response for key if it is younger than CacheTTL.
func (c *Cache) lookup(key string) (entry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	if !ok || time.Since(e.sent) >= CacheTTL {
		return entry{}, false
	}
	return e, true
}

// store caches a response. When the cache is full, it drops the expired entries,
// or the oldest one if none has expired.
func (c *Cache) store(key string, e entry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.entries) >= cacheSize {
		var oldest string
		for k, old := range c.entries {
			if time.Since(old.sent) >= CacheTTL {
				delete(c.entries, k)
			} else if oldest == "" || old.sent.Before(c.entries[oldest].sent) {
				oldest = k
			}
		}
		if len(c.entries) >= cacheSize {
			delete(c.entries, oldest)
		}
	}
	c.entries[key] = e
}
