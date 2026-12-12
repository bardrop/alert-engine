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
