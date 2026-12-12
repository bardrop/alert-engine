package market

import (
	"testing"
	"testing/synctest"
	"time"
)

// A Cache holds at most maxBytes of response bodies: past that, the oldest
// responses go first. A body bigger than the whole cap is not kept.
func TestCacheDropsTheOldestPastItsByteCap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewCache()
		c.maxBytes = 10
		for _, key := range []string{"a", "b", "c"} {
			c.put(key, entry{body: []byte("1234"), sent: time.Now()})
			time.Sleep(time.Second)
		}
		if _, ok := c.fresh("a"); ok {
			t.Error("a is kept, want it dropped: a, b and c take 12 bytes, over the cap of 10")
		}
		for _, key := range []string{"b", "c"} {
			if _, ok := c.fresh(key); !ok {
				t.Errorf("%s is dropped, want it kept", key)
			}
		}
		c.put("big", entry{body: make([]byte, 11), sent: time.Now()})
		if _, ok := c.fresh("big"); ok {
			t.Error("an 11-byte body is kept, want it skipped: it is bigger than the whole cap")
		}
		if c.bytes != 8 {
			t.Errorf("bytes = %d, want 8 (b and c)", c.bytes)
		}
	})
}
