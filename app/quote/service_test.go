package quote

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bardrop/alert-engine/app/market"
)

var discard = slog.New(slog.DiscardHandler)

// A failed ask that is not Twelve Data refusing the symbol (a network error,
// a 5xx) is logged, as the client sees only "market data failed". A refusal
// is the symbol's own problem and is not.
func TestFailedAskIsLogged(t *testing.T) {
	var buf bytes.Buffer
	src := &fakeSource{errs: map[string]error{"AAPL": errors.New("dial tcp 10.0.0.1:443: connection refused")}}
	s := NewService(fakeLive{}, src, slog.New(slog.NewTextHandler(&buf, nil)))
	if _, missing := s.Quotes(context.Background(), []string{"AAPL", "NOPE"}); len(missing) != 2 {
		t.Fatalf("missing = %v, want AAPL and NOPE", missing)
	}
	log := buf.String()
	if !strings.Contains(log, "AAPL") || !strings.Contains(log, "connection refused") {
		t.Fatalf("log = %q, want the AAPL failure", log)
	}
	if strings.Contains(log, "NOPE") {
		t.Errorf("log = %q, want no line for a symbol Twelve Data refused", log)
	}
}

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
	delay  time.Duration // answer after this long, unless ctx ends first

	mu    sync.Mutex
	calls []string
}

func (f *fakeSource) Price(ctx context.Context, symbol string) (float64, time.Time, error) {
	f.mu.Lock()
	f.calls = append(f.calls, symbol)
	f.mu.Unlock()
	select {
	case <-time.After(f.delay):
	case <-ctx.Done():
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

const (
	busy    = "market data did not answer within 3s; retry in a few seconds"
	notHere = `refused by Twelve Data: **symbol** not found`
)

func TestFreshLiveTickNeedsNoAPICall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tick := time.Now().Add(-time.Minute)
		src := &fakeSource{}
		s := NewService(fakeLive{"BTC/USD": {Price: 90000, AsOf: tick}}, src, discard)

		got, missing := s.Quotes(t.Context(), []string{"BTC/USD"})
		if want := []Quote{{"BTC/USD", 90000, tick}}; !same(got, want) || len(missing) != 0 {
			t.Errorf("Quotes = %v %v, want %v and none missing", got, missing, want)
		}
		if asked := src.asked(); len(asked) != 0 {
			t.Errorf("asked the API for %v, want no call", asked)
		}
	})
}

func TestOldOrMissingTickAsksTheAPIInOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &fakeSource{prices: map[string]float64{"AAPL": 338.45, "MSFT": 412.1}}
		s := NewService(fakeLive{"AAPL": {Price: 330, AsOf: time.Now().Add(-fresh)}}, src, discard)

		got, _ := s.Quotes(t.Context(), []string{"MSFT", "AAPL"})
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
		s := NewService(fakeLive{"AAPL": {Price: 330, AsOf: old}}, src, discard)

		got, missing := s.Quotes(t.Context(), []string{"AAPL", "MSFT"})
		if want := []Quote{{"AAPL", 330, old}}; !same(got, want) {
			t.Errorf("Quotes = %v, want %v: the old tick beats nothing", got, want)
		}
		// The error's own text stays inside: it can name hosts and addresses.
		want := []Miss{{"MSFT", "market data failed; retry in a few seconds"}}
		if !slices.Equal(missing, want) {
			t.Errorf("missing = %v, want %v", missing, want)
		}
	})
}

// An EVAL: symbol has no API data: only its tick counts, however old.
func TestEvalSymbolUsesOnlyItsTick(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		old := time.Now().Add(-time.Hour)
		src := &fakeSource{}
		s := NewService(fakeLive{"EVAL:A": {Price: 101, AsOf: old}}, src, discard)

		got, missing := s.Quotes(t.Context(), []string{"EVAL:A", "EVAL:B"})
		if want := []Quote{{"EVAL:A", 101, old}}; !same(got, want) {
			t.Errorf("Quotes = %v, want %v", got, want)
		}
		want := []Miss{{"EVAL:B", "no tick yet; EVAL: symbols get prices only from POST /eval/ticks"}}
		if !slices.Equal(missing, want) {
			t.Errorf("missing = %v, want %v", missing, want)
		}
		if asked := src.asked(); len(asked) != 0 {
			t.Errorf("asked the API for %v, want no call", asked)
		}
	})
}

func TestUnknownSymbolIsNotAskedForAgainForAWhile(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &fakeSource{}
		s := NewService(fakeLive{}, src, discard)

		reasons := []string{notHere}
		for range 2 {
			reasons = append(reasons, "refused by Twelve Data at 2000-01-01T00:00:00Z: **symbol** not found; not asked again before 2000-01-01T00:10:00Z")
		}
		for _, want := range reasons {
			if got, missing := s.Quotes(t.Context(), []string{"NOPE"}); len(got) != 0 || !slices.Equal(missing, []Miss{{"NOPE", want}}) {
				t.Fatalf("Quotes = %v %v, want none and NOPE missing: %q", got, missing, want)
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

// The ask is shared, so a caller that leaves does not fail the others
// waiting on it.
func TestCanceledCallerDoesNotFailTheSharedAsk(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &fakeSource{prices: map[string]float64{"AAPL": 338.45}, delay: time.Second}
		s := NewService(fakeLive{}, src, discard)

		first, cancel := context.WithCancel(t.Context())
		go s.Quotes(first, []string{"AAPL"})
		synctest.Wait() // the first caller's ask is in flight
		var got []Quote
		done := make(chan struct{})
		go func() {
			got, _ = s.Quotes(t.Context(), []string{"AAPL"})
			close(done)
		}()
		synctest.Wait() // the second caller waits on the same ask
		cancel()
		<-done
		if want := []Quote{{"AAPL", 338.45, time.Now()}}; !same(got, want) {
			t.Errorf("Quotes = %v, want %v", got, want)
		}
		if asked := src.asked(); len(asked) != 1 {
			t.Errorf("asked the API %d times, want 1 shared ask", len(asked))
		}
	})
}

// The shared ask has its own time limit: once it ends, the next caller asks
// again instead of joining an ask that hangs.
func TestSharedAskHasItsOwnTimeLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &fakeSource{delay: time.Hour}
		s := NewService(fakeLive{}, src, discard)

		s.Quotes(t.Context(), []string{"AAPL"})
		synctest.Wait() // let the first ask finish, if it can
		s.Quotes(t.Context(), []string{"AAPL"})
		if n := len(src.asked()); n != 2 {
			t.Errorf("asked the API %d times, want 2: the first ask gives up after %v", n, askTimeout)
		}
	})
}

// A caller that has already left starts no ask: it would spend a credit for
// no one.
func TestGoneCallerStartsNoAsk(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &fakeSource{prices: map[string]float64{"AAPL": 338.45}}
		s := NewService(fakeLive{}, src, discard)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		_, missing := s.Quotes(ctx, []string{"AAPL"})
		synctest.Wait() // an ask, if one started, has run
		if asked := src.asked(); len(asked) != 0 {
			t.Errorf("asked the API for %v, want no call", asked)
		}
		if want := []Miss{{"AAPL", busy}}; !slices.Equal(missing, want) {
			t.Errorf("missing = %v, want %v", missing, want)
		}
	})
}

func TestSlowAPIDoesNotHoldThePage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		s := NewService(fakeLive{}, &fakeSource{delay: time.Hour}, discard)

		got, missing := s.Quotes(t.Context(), []string{"AAPL", "MSFT"})
		if want := []Miss{{"AAPL", busy}, {"MSFT", busy}}; len(got) != 0 || !slices.Equal(missing, want) {
			t.Errorf("Quotes = %v %v, want none and %v", got, missing, want)
		}
		if waited := time.Since(start); waited != askTimeout {
			t.Errorf("waited %v, want %v", waited, askTimeout)
		}
	})
}

// Every symbol without a price is listed, in the order asked, with why.
func TestEverySymbolWithoutAPriceSaysWhy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limited := &market.APIError{Code: 429, Message: "You have run out of API credits for the current minute"}
		src := &fakeSource{prices: map[string]float64{"AAPL": 338.45}, errs: map[string]error{"MSFT": limited}}
		s := NewService(fakeLive{}, src, discard)

		got, missing := s.Quotes(t.Context(), []string{"NOPE", "AAPL", "EVAL:B", "MSFT"})
		if want := []Quote{{"AAPL", 338.45, time.Now()}}; !same(got, want) {
			t.Errorf("Quotes = %v, want %v", got, want)
		}
		want := []Miss{
			{"NOPE", notHere},
			{"EVAL:B", "no tick yet; EVAL: symbols get prices only from POST /eval/ticks"},
			{"MSFT", "market data failed: You have run out of API credits for the current minute; retry in a few seconds"},
		}
		if !slices.Equal(missing, want) {
			t.Errorf("missing = %v\nwant %v", missing, want)
		}
		// A 429 may pass on a retry, so it is not remembered like a refusal.
		s.Quotes(t.Context(), []string{"MSFT"})
		if asked := src.asked(); !slices.Equal(asked, []string{"AAPL", "MSFT", "MSFT", "NOPE"}) {
			t.Errorf("asked the API for %v, want MSFT twice", asked)
		}
	})
}
