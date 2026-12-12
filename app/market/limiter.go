package market

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrNoCredits means no credit frees up before the caller's deadline, so
// waiting for one would only end in a timeout.
var ErrNoCredits = errors.New("no Twelve Data credits left before the deadline")

// Limiter spends Twelve Data credits within a per-minute budget (fixed windows aligned to the wall-clock minute).
// Each budget has its own Limiter. The Limiters of one API key share a Key, so a 429 on any of them stops all.
type Limiter struct {
	perMinute int
	key       *Key
	lenders   []*Limiter // budgets whose credits left this minute it may use once its own are spent

	mu     sync.Mutex
	window time.Time // start of the current minute
	used   int       // credits spent in window
}

// Key is shared by the Limiters of one API key. A 429 means the key has no
// credits left this minute, whatever each budget's count says, so after one
// no Limiter of the key spends until the next minute.
type Key struct {
	mu     sync.Mutex
	until  time.Time // no Limiter of the key spends before this time
	minute time.Time // the minute used counts
	used   int       // credits the key spent in minute: Twelve Data's count from Preset, then ours
	limit  int       // the key's credits a minute; 0 until Preset names it
}

// Preset counts the credits the key already spent in minute, as Twelve Data
// counts them, and sets the key's credits a minute. A new process does not
// know what the old one spent this minute; with Twelve Data's count every
// budget of the key stops when the key's minute is spent, not on a 429. A
// count for another minute than the current one is ignored.
func (k *Key) Preset(minute time.Time, used, limit int) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if limit > 0 {
		k.limit = limit
	}
	now := time.Now().Truncate(time.Minute)
	if !minute.Equal(now) {
		return
	}
	if !k.minute.Equal(now) {
		k.minute, k.used = now, 0
	}
	k.used = max(k.used, used) // Twelve Data's count includes ours
}

// take spends one of the key's credits in the minute of now; false when the
// key's minute is spent.
func (k *Key) take(now time.Time) bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	if m := now.Truncate(time.Minute); m.After(k.minute) {
		k.minute, k.used = m, 0
	}
	if k.limit > 0 && k.used >= k.limit {
		return false
	}
	k.used++
	return true
}

// left reports whether the key has a credit left in the minute of now.
func (k *Key) left(now time.Time) bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	if now.Truncate(time.Minute).After(k.minute) {
		return true // a new minute: take starts it from 0
	}
	return k.limit == 0 || k.used < k.limit
}

// refund gives back a credit take spent in the minute of now.
func (k *Key) refund(now time.Time) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if now.Truncate(time.Minute).Equal(k.minute) && k.used > 0 {
		k.used--
	}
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

// Borrow lets l, once its own credits this minute are spent, use the credits
// lenders have left this minute; a lender then has that much less for
// itself. Call it before l is used.
func (l *Limiter) Borrow(lenders ...*Limiter) {
	l.lenders = append(l.lenders, lenders...)
}

// Take spends one credit. When the current minute is spent, it waits for the next one.
// It returns ctx.Err() if ctx ends first, and at once an error that wraps
// ErrNoCredits if ctx's deadline comes before the next credit.
func (l *Limiter) Take(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		wait, ok := l.reserve()
		if ok {
			return nil
		}
		if err := tooLate(ctx, wait); err != nil {
			return err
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

// Ready returns an error that wraps ErrNoCredits if ctx's deadline comes
// before l's next credit, and nil otherwise. It spends nothing.
func (l *Limiter) Ready(ctx context.Context) error {
	return tooLate(ctx, l.next(time.Now()))
}

// tooLate returns an error that wraps ErrNoCredits if ctx's deadline comes
// before the next credit, wait from now.
func tooLate(ctx context.Context, wait time.Duration) error {
	if deadline, ok := ctx.Deadline(); ok && wait > 0 && !time.Now().Add(wait).Before(deadline) {
		return fmt.Errorf("%w: the next one frees in %s", ErrNoCredits, wait.Round(time.Second))
	}
	return nil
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

// reserve spends a credit if the key and l (or one of its lenders) have one
// left this minute. Otherwise it returns how long to wait for the next minute.
func (l *Limiter) reserve() (wait time.Duration, ok bool) {
	now := time.Now()
	if wait := l.key.blocked(now); wait > 0 {
		return wait, false
	}
	next := now.Truncate(time.Minute).Add(time.Minute).Sub(now)
	if !l.key.take(now) {
		return next, false
	}
	if l.spare(now) {
		return 0, true
	}
	for _, from := range l.lenders {
		if from.spare(now) {
			return 0, true
		}
	}
	l.key.refund(now)
	return next, false
}

// next returns how long until l can spend a credit, as reserve would find
// it; 0 means now. It spends nothing.
func (l *Limiter) next(now time.Time) time.Duration {
	if wait := l.key.blocked(now); wait > 0 {
		return wait
	}
	toNextMinute := now.Truncate(time.Minute).Add(time.Minute).Sub(now)
	if !l.key.left(now) {
		return toNextMinute
	}
	if l.left(now) {
		return 0
	}
	for _, from := range l.lenders {
		if from.left(now) {
			return 0
		}
	}
	return toNextMinute
}

// left reports whether l has one of its own credits left this minute.
func (l *Limiter) left(now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.roll(now)
	return l.used < l.perMinute
}

// spare spends one of l's own credits this minute, if it has one left.
func (l *Limiter) spare(now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.roll(now)
	if l.used < l.perMinute {
		l.used++
		return true
	}
	return false
}

// roll starts a new window when a new wall-clock minute has begun. The caller holds l.mu.
func (l *Limiter) roll(now time.Time) {
	if minute := now.Truncate(time.Minute); minute.After(l.window) {
		l.window, l.used = minute, 0
	}
}
