package quote

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bardrop/alert-engine/app/market"
)

// fakeLive is the engine's last ticks.
type fakeLive map[string]Quote

func (f fakeLive) LastPrice(symbol string) (float64, time.Time, bool) {
	q, ok := f[symbol]
	return q.Price, q.AsOf, ok
}

// fakeSource answers from prices, or with errs; it records every call.
type fakeSource struct {
	prices map[string]float64
	errs   map[string]error
	block  bool // wait until the caller gives up

	mu    sync.Mutex
	calls []string
}

func (f *fakeSource) Price(ctx context.Context, symbol string) (float64, time.Time, error) {
	f.mu.Lock()
	f.calls = append(f.calls, symbol)
	f.mu.Unlock()
	if f.block {
		<-ctx.Done()
		return 0, time.Time{}, ctx.Err()
	}
	if err := f.errs[symbol]; err != nil {
		return 0, time.Time{}, err
	}
	p, ok := f.prices[symbol]
	if !ok {
		return 0, time.Time{}, &market.APIError{Code: 404, Message: "**symbol** not found"}
	}
	return p, time.Now(), nil
}

func (f *fakeSource) asked() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Sorted(slices.Values(f.calls))
}

func same(a, b []Quote) bool {
	return slices.EqualFunc(a, b, func(x, y Quote) bool {
		return x.Symbol == y.Symbol && x.Price == y.Price && x.AsOf.Equal(y.AsOf)
	})
}

func TestFreshLiveTickNeedsNoAPICall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tick := time.Now().Add(-time.Minute)
		src := &fakeSource{}
		s := NewService(fakeLive{"BTC/USD": {Price: 90000, AsOf: tick}}, src)

		got := s.Quotes(t.Context(), []string{"BTC/USD"})
		if want := []Quote{{"BTC/USD", 90000, tick}}; !same(got, want) {
			t.Errorf("Quotes = %v, want %v", got, want)
		}
		if asked := src.asked(); len(asked) != 0 {
			t.Errorf("asked the API for %v, want no call", asked)
		}
	})
}

func TestOldOrMissingTickAsksTheAPIInOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &fakeSource{prices: map[string]float64{"AAPL": 338.45, "MSFT": 412.1}}
		s := NewService(fakeLive{"AAPL": {Price: 330, AsOf: time.Now().Add(-fresh)}}, src)

		got := s.Quotes(t.Context(), []string{"MSFT", "AAPL"})
		want := []Quote{{"MSFT", 412.1, time.Now()}, {"AAPL", 338.45, time.Now()}}
		if !same(got, want) {
			t.Errorf("Quotes = %v, want %v", got, want)
		}
		if asked := src.asked(); !slices.Equal(asked, []string{"AAPL", "MSFT"}) {
			t.Errorf("asked the API for %v, want AAPL and MSFT", asked)
		}
	})
}

func TestAPIFailureFallsBackToTheOldTick(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		old := time.Now().Add(-time.Hour)
		down := errors.New("connection refused")
		src := &fakeSource{errs: map[string]error{"AAPL": down, "MSFT": down}}
		s := NewService(fakeLive{"AAPL": {Price: 330, AsOf: old}}, src)

		got := s.Quotes(t.Context(), []string{"AAPL", "MSFT"})
		if want := []Quote{{"AAPL", 330, old}}; !same(got, want) {
			t.Errorf("Quotes = %v, want %v: the old tick beats nothing, and MSFT has no price", got, want)
		}
	})
}

// An EVAL: symbol has no API data: only its tick counts, however old.
func TestEvalSymbolUsesOnlyItsTick(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		old := time.Now().Add(-time.Hour)
		src := &fakeSource{}
		s := NewService(fakeLive{"EVAL:A": {Price: 101, AsOf: old}}, src)

		got := s.Quotes(t.Context(), []string{"EVAL:A", "EVAL:B"})
		if want := []Quote{{"EVAL:A", 101, old}}; !same(got, want) {
			t.Errorf("Quotes = %v, want %v", got, want)
		}
		if asked := src.asked(); len(asked) != 0 {
			t.Errorf("asked the API for %v, want no call", asked)
		}
	})
}

func TestUnknownSymbolIsNotAskedForAgainForAWhile(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &fakeSource{}
		s := NewService(fakeLive{}, src)

		for range 3 {
			if got := s.Quotes(t.Context(), []string{"NOPE"}); len(got) != 0 {
				t.Fatalf("Quotes = %v, want none", got)
			}
		}
		if asked := src.asked(); len(asked) != 1 {
			t.Fatalf("asked the API %d times, want 1: an unknown symbol is remembered", len(asked))
		}
		time.Sleep(missTTL)
		s.Quotes(t.Context(), []string{"NOPE"})
		if asked := src.asked(); len(asked) != 2 {
			t.Errorf("asked the API %d times, want 2: the miss expires after %v", len(asked), missTTL)
		}
	})
}

func TestSlowAPIDoesNotHoldThePage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		s := NewService(fakeLive{}, &fakeSource{block: true})

		if got := s.Quotes(t.Context(), []string{"AAPL", "MSFT"}); len(got) != 0 {
			t.Errorf("Quotes = %v, want none", got)
		}
		if waited := time.Since(start); waited != askTimeout {
			t.Errorf("waited %v, want %v", waited, askTimeout)
		}
	})
}
