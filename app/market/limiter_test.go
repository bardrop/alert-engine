package market

import (
	"context"
	"errors"
	"maps"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// The synctest clock starts at 2000-01-01 00:00:00 UTC.

func TestLimiterWaitsForTheNextMinute(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sleepUntil("2000-01-01T00:00:10Z")
		l := NewLimiter(3, nil)

		for range 3 {
			take(t, l, "2000-01-01T00:00:10Z")
		}
		take(t, l, "2000-01-01T00:01:00Z")
	})
}

func TestLimiterSpent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sleepUntil("2000-01-01T00:00:10Z")
		l := NewLimiter(3, nil)

		take(t, l, "2000-01-01T00:00:10Z")
		l.Spent()
		for range 3 { // the next minute has its full budget
			take(t, l, "2000-01-01T00:01:00Z")
		}
	})
}

func TestLimiterTakeHonorsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := NewLimiter(1, nil)
		take(t, l, "2000-01-01T00:00:00Z")

		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(5*time.Second, cancel)
		if err := l.Take(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("Take = %v, want context.Canceled", err)
		}
		if now := time.Now(); !now.Equal(at("2000-01-01T00:00:05Z")) {
			t.Errorf("Take returned at %v, want when ctx was canceled", now.UTC())
		}
	})
}

func TestLimiterConcurrentTakes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := NewLimiter(3, nil)
		var (
			mu        sync.Mutex
			perMinute = map[string]int{}
			wg        sync.WaitGroup
		)
		for range 7 {
			wg.Go(func() {
				if err := l.Take(t.Context()); err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				perMinute[time.Now().UTC().Format(time.TimeOnly)]++
				mu.Unlock()
			})
		}
		wg.Wait()

		want := map[string]int{"00:00:00": 3, "00:01:00": 3, "00:02:00": 1}
		if !maps.Equal(perMinute, want) {
			t.Errorf("Takes per minute = %v, want %v", perMinute, want)
		}
	})
}

// take calls l.Take and checks the (fake) time it returned at.
func take(t *testing.T, l *Limiter, want string) {
	t.Helper()
	if err := l.Take(t.Context()); err != nil {
		t.Fatal(err)
	}
	if now := time.Now(); !now.Equal(at(want)) {
		t.Fatalf("Take returned at %v, want %s", now.UTC(), want)
	}
}

// A 429 on one budget means the whole key is out of credits this minute, so
// every budget of the key waits for the next minute, then has its full budget.
func TestSpentStopsEveryLimiterOfTheKey(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sleepUntil("2000-01-01T00:00:10Z")
		key := NewKey()
		a, b := NewLimiter(3, key), NewLimiter(3, key)
		other := NewLimiter(3, nil) // another key

		take(t, b, "2000-01-01T00:00:10Z")
		a.Spent()
		take(t, other, "2000-01-01T00:00:10Z")
		for range 3 {
			take(t, b, "2000-01-01T00:01:00Z")
		}
		take(t, a, "2000-01-01T00:01:00Z")
	})
}

// A budget that is spent for the minute may use what its lenders left this
// minute, as backtests do with the daily and news budgets; a lender then has
// that much less for itself.
func TestLimiterBorrowsWhatLendersLeave(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sleepUntil("2000-01-01T00:00:10Z")
		key := NewKey()
		lender := NewLimiter(2, key)
		l := NewLimiter(1, key)
		l.Borrow(lender)
		for range 3 { // 1 of its own, then the lender's 2
			take(t, l, "2000-01-01T00:00:10Z")
		}
		take(t, l, "2000-01-01T00:01:00Z")
		take(t, lender, "2000-01-01T00:01:00Z")
		take(t, lender, "2000-01-01T00:01:00Z")
		take(t, lender, "2000-01-01T00:02:00Z") // its own budget only: it borrows from no one
	})
}

// A new process does not know what the old one spent this minute. Twelve
// Data's own count, preset on the key, caps every budget of the key for the
// rest of that minute; the next minute is full again.
func TestKeyPresetCapsTheMinute(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sleepUntil("2000-01-01T00:00:10Z")
		key := NewKey()
		a, b := NewLimiter(5, key), NewLimiter(5, key)
		key.Preset(at("2000-01-01T00:00:00Z"), 7, 10) // 3 left this minute
		take(t, a, "2000-01-01T00:00:10Z")
		take(t, b, "2000-01-01T00:00:10Z")
		take(t, a, "2000-01-01T00:00:10Z")
		take(t, b, "2000-01-01T00:01:00Z")
		for range 5 {
			take(t, a, "2000-01-01T00:01:00Z")
		}
	})
}

// A count for another minute says nothing about this one.
func TestKeyPresetForAnotherMinuteIsIgnored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sleepUntil("2000-01-01T00:00:10Z")
		key := NewKey()
		l := NewLimiter(5, key)
		key.Preset(at("1999-12-31T23:59:00Z"), 10, 10)
		for range 5 {
			take(t, l, "2000-01-01T00:00:10Z")
		}
	})
}

// A Take that finds its budget spent waits, and spends none of the key's
// credits meanwhile: the other budgets keep all of the key's minute.
func TestKeyCountsOnlyCreditsSpent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sleepUntil("2000-01-01T00:00:10Z")
		key := NewKey()
		key.Preset(at("2000-01-01T00:00:00Z"), 0, 3)
		a, b := NewLimiter(1, key), NewLimiter(5, key)
		take(t, a, "2000-01-01T00:00:10Z")
		waited := make(chan time.Time)
		go func() { // a's budget is spent: it waits for the next minute
			_ = a.Take(t.Context())
			waited <- time.Now()
		}()
		synctest.Wait()
		take(t, b, "2000-01-01T00:00:10Z")
		take(t, b, "2000-01-01T00:00:10Z") // the key's 3rd credit: the waiting Take spent none
		if got := <-waited; !got.Equal(at("2000-01-01T00:01:00Z")) {
			t.Fatalf("the waiting Take returned at %v, want 00:01:00", got.UTC())
		}
	})
}

// A Take whose deadline comes before the next credit fails at once with
// ErrNoCredits: waiting would only end in a timeout, and a caller like
// GET /quotes would hang for nothing. A deadline after the next credit still
// waits for it.
func TestLimiterTakeFailsFastPastItsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sleepUntil("2000-01-01T00:00:10Z")
		l := NewLimiter(1, nil)
		take(t, l, "2000-01-01T00:00:10Z") // the next credit is at 00:01:00

		short, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		if err := l.Take(short); !errors.Is(err, ErrNoCredits) {
			t.Fatalf("Take = %v, want ErrNoCredits", err)
		}
		if now := time.Now(); !now.Equal(at("2000-01-01T00:00:10Z")) {
			t.Fatalf("Take returned at %v, want at once", now.UTC())
		}

		long, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		if err := l.Take(long); err != nil {
			t.Fatalf("Take = %v, want the credit at 00:01:00", err)
		}
		if now := time.Now(); !now.Equal(at("2000-01-01T00:01:00Z")) {
			t.Fatalf("Take returned at %v, want 00:01:00", now.UTC())
		}
	})
}

// Ready spends nothing and finds the next credit as Take would: the key's
// minute (Twelve Data's count, preset), then the Limiter's own budget, then
// its lenders'. A caller whose deadline comes before it gets ErrNoCredits.
func TestLimiterReadyFindsTheNextCreditLikeTake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sleepUntil("2000-01-01T00:00:10Z")
		ready := func(l *Limiter) error {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			return l.Ready(ctx)
		}

		spentKey := NewKey()
		spentKey.Preset(at("2000-01-01T00:00:00Z"), 5, 5)
		if err := ready(NewLimiter(3, spentKey)); !errors.Is(err, ErrNoCredits) {
			t.Errorf("key spent: Ready = %v, want ErrNoCredits", err)
		}

		key := NewKey()
		lender := NewLimiter(1, key)
		l := NewLimiter(1, key)
		l.Borrow(lender)
		take(t, l, "2000-01-01T00:00:10Z")
		if err := ready(l); err != nil {
			t.Errorf("own budget spent, lender has one: Ready = %v, want nil", err)
		}
		take(t, l, "2000-01-01T00:00:10Z") // the lender's
		if err := ready(l); !errors.Is(err, ErrNoCredits) {
			t.Errorf("own budget and lender spent: Ready = %v, want ErrNoCredits", err)
		}
		if err := l.Ready(t.Context()); err != nil {
			t.Errorf("no deadline: Ready = %v, want nil: the caller may wait", err)
		}

		sleepUntil("2000-01-01T00:01:00Z")
		for name, l := range map[string]*Limiter{"key spent": NewLimiter(3, spentKey), "budgets spent": l} {
			if err := ready(l); err != nil {
				t.Errorf("%s, then a new minute: Ready = %v, want nil", name, err)
			}
		}
	})
}
