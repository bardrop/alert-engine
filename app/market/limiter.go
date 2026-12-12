package market

import (
	"context"
	"sync"
	"time"
)

// Limiter spends Twelve Data credits within a per-minute budget (fixed windows aligned to the wall-clock minute).
// One Limiter is shared by everything that calls the API, because the budget is for the whole key.
type Limiter struct {
	perMinute int

	mu     sync.Mutex
	window time.Time // start of the current minute
	used   int       // credits spent in window
}

// NewLimiter returns a Limiter that allows perMinute credits in each wall-clock minute. perMinute must be positive.
func NewLimiter(perMinute int) *Limiter {
	if perMinute < 1 {
		panic("market: NewLimiter: perMinute must be positive")
	}
	return &Limiter{perMinute: perMinute}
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

// Spent marks the current minute as fully spent, so the next Take waits for the next minute.
// Call it on a 429: the API says the minute's credits are gone, whatever our count says.
func (l *Limiter) Spent() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.roll(time.Now())
	l.used = l.perMinute
}

// reserve spends a credit if the current minute has one left.
// Otherwise it returns how long to wait for the next minute.
func (l *Limiter) reserve() (wait time.Duration, ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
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
