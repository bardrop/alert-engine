// Package quote gives the latest price of symbols, for the trader's page.
package quote

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/singleflight"

	"github.com/bardrop/alert-engine/app/market"
)

const (
	fresh       = 10 * time.Minute // a live tick younger than this needs no API call
	missTTL     = 10 * time.Minute // a symbol the API does not know is not asked for again before this
	askTimeout  = 3 * time.Second  // the page never waits longer for the API
	asksAtATime = 4
)

// Live gives the engine's last committed tick of a symbol: *engine.Engine in the app.
type Live interface {
	LastPrice(symbol string) (price float64, at time.Time, ok bool)
}

// Source asks the market for the latest price: *market.Client in the app.
type Source interface {
	Price(ctx context.Context, symbol string) (price float64, asOf time.Time, err error)
}

// Quote is the latest known price of a symbol.
type Quote struct {
	Symbol string
	Price  float64
	AsOf   time.Time
}

// Service finds latest prices. A fresh live tick costs nothing; otherwise it
// asks the API, which costs a credit unless the client has it cached.
type Service struct {
	live Live
	src  Source
	asks singleflight.Group // one API call per symbol at a time

	mu     sync.Mutex
	misses map[string]time.Time // symbol: when the API said it does not know it
}

// NewService returns a Service.
func NewService(live Live, src Source) *Service {
	return &Service{live: live, src: src, misses: map[string]time.Time{}}
}

// Quotes returns the latest price of each symbol it can find, in the order
// given, within askTimeout. A symbol with no price is left out.
func (s *Service) Quotes(ctx context.Context, symbols []string) []Quote {
	ctx, cancel := context.WithTimeout(ctx, askTimeout)
	defer cancel()
	found := make([]*Quote, len(symbols))
	var g errgroup.Group
	g.SetLimit(asksAtATime)
	for i, symbol := range symbols {
		g.Go(func() error {
			if q, ok := s.quote(ctx, symbol); ok {
				found[i] = &q
			}
			return nil
		})
	}
	_ = g.Wait() // quote reports no errors: a symbol without a price is left out
	quotes := make([]Quote, 0, len(symbols))
	for _, q := range found {
		if q != nil {
			quotes = append(quotes, *q)
		}
	}
	return quotes
}

// quote returns the fresh live tick, else the API's price, else an old live
// tick: an old price beats none.
func (s *Service) quote(ctx context.Context, symbol string) (Quote, bool) {
	price, at, live := s.live.LastPrice(symbol)
	if live && time.Since(at) < fresh {
		return Quote{symbol, price, at}, true
	}
	if !s.missed(symbol) {
		v, err, _ := s.asks.Do(symbol, func() (any, error) {
			p, asOf, err := s.src.Price(ctx, symbol)
			return Quote{symbol, p, asOf}, err
		})
		if err == nil {
			return v.(Quote), true
		}
		if rejected(err) {
			s.miss(symbol)
		}
	}
	return Quote{symbol, price, at}, live
}

func (s *Service) missed(symbol string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	at, ok := s.misses[symbol]
	return ok && time.Since(at) < missTTL
}

// miss remembers that the API rejected symbol, and forgets expired misses.
func (s *Service) miss(symbol string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for sym, at := range s.misses {
		if time.Since(at) >= missTTL {
			delete(s.misses, sym)
		}
	}
	s.misses[symbol] = time.Now()
}

// rejected reports whether the API refused the request itself (a 4xx other
// than 429), such as an unknown symbol: asking again soon would only spend
// credits.
func rejected(err error) bool {
	apiErr, ok := errors.AsType[*market.APIError](err)
	return ok && apiErr.Code >= 400 && apiErr.Code < 500 && apiErr.Code != http.StatusTooManyRequests
}
