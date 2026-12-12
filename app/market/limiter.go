package market

import (
	"context"
	"sync"
	"time"
)

// Limiter spends Twelve Data credits within a per-minute budget (fixed windows aligned to the wall-clock minute).
// Each budget has its own Limiter. The Limiters of one API key share a Key, so a 429 on any of them stops all.
type Limiter struct {
	perMinute int
	key       *Key

	mu     sync.Mutex
	window time.Time // start of the current minute
	used   int       // credits spent in window
}

// Key is shared by the Limiters of one API key. A 429 means the key has no
// credits left this minute, whatever each budget's count says, so after one
// no Limiter of the key spends until the next minute.
type Key struct {
	mu    sync.Mutex
	until time.Time // no Limiter of the key spends before this time
}

// NewKey returns a Key for a set of Limiters that spend the same API key.
func NewKey() *Key { return &Key{} }

// spent blocks the key until the minute after now.
func (k *Key) spent(now time.Time) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if next := now.Truncate(time.Minute).Add(time.Minute); next.After(k.until) {
		k.until = next
	}
}

// blocked returns how long the key stays blocked after now; 0 or less if it is not.
func (k *Key) blocked(now time.Time) time.Duration {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.until.Sub(now)
}

// NewLimiter returns a Limiter that allows perMinute credits in each wall-clock minute. perMinute must be positive.
// key is shared with the other Limiters of the same API key; nil gives the Limiter a key of its own.
func NewLimiter(perMinute int, key *Key) *Limiter {
	if perMinute < 1 {
		panic("market: NewLimiter: perMinute must be positive")
	}
	if key == nil {
		key = NewKey()
	}
	return &Limiter{perMinute: perMinute, key: key}
}

// Take spends one credit. When the current minute is spent, it waits for the next one.
// It returns ctx.Err() if ctx ends first.
func (l *Limiter) Take(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		wait, ok := l.reserve()
		if ok {
			return nil
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// Spent marks the current minute as fully spent for every Limiter of the key, so their next Take waits
// for the next minute. Call it on a 429: the API says the key's credits are gone, whatever our counts say.
func (l *Limiter) Spent() {
	now := time.Now()
	l.key.spent(now)
	l.mu.Lock()
	defer l.mu.Unlock()
	l.roll(now)
	l.used = l.perMinute
}

// reserve spends a credit if the current minute has one left.
// Otherwise it returns how long to wait for the next minute.
func (l *Limiter) reserve() (wait time.Duration, ok bool) {
	now := time.Now()
	if wait := l.key.blocked(now); wait > 0 {
		return wait, false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.roll(now)
	if l.used < l.perMinute {
		l.used++
		return 0, true
	}
	return l.window.Add(time.Minute).Sub(now), false
}

// roll starts a new window when a new wall-clock minute has begun. The caller holds l.mu.
func (l *Limiter) roll(now time.Time) {
	if minute := now.Truncate(time.Minute); minute.After(l.window) {
		l.window, l.used = minute, 0
	}
}
