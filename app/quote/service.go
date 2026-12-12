// Package quote gives the latest price of symbols, for the trader's page.
package quote

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/singleflight"

	"github.com/bardrop/alert-engine/app/engine"
	"github.com/bardrop/alert-engine/app/market"
)

const (
	fresh       = 10 * time.Minute // a live tick younger than this needs no API call
	missTTL     = 10 * time.Minute // a symbol the API does not know is not asked for again before this
	askTimeout  = 3 * time.Second  // the page never waits longer for the API
	asksAtATime = 4
	warnEvery   = time.Minute // failed asks are logged at most this often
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
	log  *slog.Logger
	asks singleflight.Group // one API call per symbol at a time

	mu      sync.Mutex
	misses  map[string]refusal // symbols the API refused lately
	warned  time.Time          // when a failed ask was last logged
	skipped int                // failed asks not logged since then
}

// refusal is when the API refused a symbol, and its reason.
type refusal struct {
	at     time.Time
	reason string
}

// NewService returns a Service that logs to log the asks that failed for a
// reason other than Twelve Data refusing the symbol.
func NewService(live Live, src Source, log *slog.Logger) *Service {
	return &Service{live: live, src: src, log: log, misses: map[string]refusal{}}
}

// Miss is a symbol with no price, and why.
type Miss struct {
	Symbol string
	Reason string
}

var (
	errNoEvalTick = errors.New("no tick yet; EVAL: symbols get prices only from POST /eval/ticks")
	errNoAnswer   = fmt.Errorf("market data did not answer within %v; retry in a few seconds", askTimeout)
	errFailed     = errors.New("market data failed; retry in a few seconds")
	errNoCredits  = errors.New("no credits left for prices this minute; retry next minute")
)

// Quotes returns the latest price of each symbol it can find, in the order
// given, within askTimeout, and each symbol it cannot, with why.
func (s *Service) Quotes(ctx context.Context, symbols []string) ([]Quote, []Miss) {
	ctx, cancel := context.WithTimeout(ctx, askTimeout)
	defer cancel()
	found := make([]Quote, len(symbols))
	why := make([]error, len(symbols))
	var g errgroup.Group
	g.SetLimit(asksAtATime)
	for i, symbol := range symbols {
		g.Go(func() error {
			found[i], why[i] = s.quote(ctx, symbol)
			return nil
		})
	}
	_ = g.Wait() // a symbol's failure is its own: it goes in why
	quotes := make([]Quote, 0, len(symbols))
	var missing []Miss
	for i, q := range found {
		if why[i] != nil {
			missing = append(missing, Miss{symbols[i], why[i].Error()})
			continue
		}
		quotes = append(quotes, q)
	}
	return quotes, missing
}

// quote returns the fresh live tick, else the API's price, else an old live
// tick: an old price beats none. The error says why there is no price.
func (s *Service) quote(ctx context.Context, symbol string) (Quote, error) {
	price, at, live := s.live.LastPrice(symbol)
	if live && time.Since(at) < fresh {
		return Quote{symbol, price, at}, nil
	}
	q, err := s.ask(ctx, symbol)
	if err != nil && live {
		return Quote{symbol, price, at}, nil
	}
	return q, err
}

// ask gets the API's price, or says why there is none. An EVAL: symbol has
// no API data. A caller that has left starts no ask: it would spend a credit
// for no one.
func (s *Service) ask(ctx context.Context, symbol string) (Quote, error) {
	if strings.HasPrefix(symbol, engine.EvalPrefix) {
		return Quote{}, errNoEvalTick
	}
	if r, ok := s.refused(symbol); ok {
		return Quote{}, fmt.Errorf("refused by Twelve Data at %s: %s; not asked again before %s",
			r.at.UTC().Format(time.RFC3339), r.reason, r.at.Add(missTTL).UTC().Format(time.RFC3339))
	}
	if ctx.Err() != nil {
		return Quote{}, errNoAnswer
	}
	// Callers of the symbol share the ask, so it runs on its own context:
	// a caller that leaves does not fail the others.
	ask := s.asks.DoChan(symbol, func() (any, error) {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), askTimeout)
		defer cancel()
		p, asOf, err := s.src.Price(ctx, symbol)
		switch {
		case market.Rejected(err):
			msg, _ := apiMessage(err)
			s.miss(symbol, msg)
		case err != nil: // the client sees only "market data failed"
			s.warn(symbol, err)
		}
		return Quote{symbol, p, asOf}, err
	})
	select {
	case res := <-ask:
		if res.Err != nil {
			return Quote{}, why(res.Err)
		}
		return res.Val.(Quote), nil
	case <-ctx.Done():
		return Quote{}, errNoAnswer
	}
}

// warn logs a failed ask at most once every warnEvery, with how many it
// skipped since the last line: when the credits are spent, asks fail by the
// thousand and one line says it.
func (s *Service) warn(symbol string, err error) {
	s.mu.Lock()
	if !s.warned.IsZero() && time.Since(s.warned) < warnEvery {
		s.skipped++
		s.mu.Unlock()
		return
	}
	skipped := s.skipped
	s.warned, s.skipped = time.Now(), 0
	s.mu.Unlock()
	s.log.Warn("price ask failed", "symbol", symbol, "err", err, "skipped", skipped)
}

// why is the reason a client sees for a failed ask. Only Twelve Data's own
// words pass through: other error text can name hosts and addresses.
func why(err error) error {
	msg, fromAPI := apiMessage(err)
	switch {
	case errors.Is(err, market.ErrNoCredits):
		return errNoCredits
	case errors.Is(err, context.DeadlineExceeded): // the ask's own time ran out
		return errNoAnswer
	case market.Rejected(err):
		return fmt.Errorf("refused by Twelve Data: %s", msg)
	case fromAPI:
		return fmt.Errorf("market data failed: %s; retry in a few seconds", msg)
	default:
		return errFailed
	}
}

// apiMessage is Twelve Data's own reason for err, if it gave one.
func apiMessage(err error) (string, bool) {
	apiErr, ok := errors.AsType[*market.APIError](err)
	if !ok {
		return "", false
	}
	return apiErr.Message, true
}

// refused returns the API's refusal of symbol, if it is recent.
func (s *Service) refused(symbol string) (refusal, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.misses[symbol]
	return r, ok && time.Since(r.at) < missTTL
}

// miss remembers that the API refused symbol, and why, and forgets expired
// misses.
func (s *Service) miss(symbol, reason string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for sym, r := range s.misses {
		if time.Since(r.at) >= missTTL {
			delete(s.misses, sym)
		}
	}
	s.misses[symbol] = refusal{time.Now(), reason}
}
