// Package daily evaluates rules on closed daily candles: the backtest over
// the last N trading days, and the worker that fires live daily rules.
package daily

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/bardrop/alert-engine/app/condition"
	"github.com/bardrop/alert-engine/app/engine"
	"github.com/bardrop/alert-engine/app/market"
	"github.com/bardrop/alert-engine/app/rule"
	"golang.org/x/sync/errgroup"
)

// Source is the market data the daily path reads: *market.Client in the
// app, recorded API responses in tests.
type Source interface {
	TimeSeries(ctx context.Context, symbol, interval string, n int) ([]market.Candle, error)
	Indicator(ctx context.Context, symbol, name, interval string, params map[string]string, n int) ([]market.Point, error)
	Fundamentals(ctx context.Context, endpoint, symbol string) (any, error)
}

// Hit is a day on which a rule would have fired.
type Hit struct {
	Symbol string
	Date   string // YYYY-MM-DD, the candle's date
	Values map[string]float64
}

// ValidationError is a request the daily path cannot serve; its text says
// what to fix.
type ValidationError struct{ Reason string }

func (e *ValidationError) Error() string { return e.Reason }

const (
	// symbolFetches bounds parallel symbol loads, to spread credit use.
	symbolFetches = 4
	// maxBacktestCredits caps one backtest's API calls, so one request
	// cannot drain the backtests' budget for a minute.
	maxBacktestCredits = 100
)

// Service runs rules over daily data.
type Service struct{ src Source }

// NewService returns a Service reading from src.
func NewService(src Source) *Service { return &Service{src: src} }

// Backtest replays the rule over each symbol's last days closed daily
// candles. The day before the window only sets the starting state (a cross
// needs a previous day; a condition already true does not fire on day 1).
// The problems say what data the API has not got for a symbol, such as the
// earnings of an ETF: comparisons on it were false.
func (s *Service) Backtest(ctx context.Context, r rule.Rule, days int) ([]Hit, []rule.Problem, error) {
	if r.Kind == condition.News {
		return nil, nil, &ValidationError{"a news rule fires on press releases, not on daily candles, so it has no backtest; backtest a rule on price, indicators or fields"}
	}
	for _, symbol := range r.Symbols {
		if strings.HasPrefix(symbol, engine.EvalPrefix) {
			return nil, nil, &ValidationError{fmt.Sprintf(
				"%s has no price history: %s symbols get ticks only from POST /eval/ticks; backtest a rule on real symbols",
				symbol, engine.EvalPrefix)}
		}
	}
	for _, spec := range r.Parsed.Indicators {
		if spec.Interval != condition.DailyInterval {
			return nil, nil, &ValidationError{fmt.Sprintf(
				"backtest needs daily data: interval %s is intraday; use interval %q in the rule's indicators",
				spec.Interval, condition.DailyInterval)}
		}
	}
	cost := len(r.Symbols) * (1 + len(r.Parsed.Indicators) + len(byEndpoint(r.Parsed.Fields)))
	if cost > maxBacktestCredits {
		return nil, nil, &ValidationError{fmt.Sprintf(
			"this backtest needs %d API credits (symbols × (1 + indicators + fundamentals endpoints)); the limit is %d per request; split the rule into rules with fewer symbols",
			cost, maxBacktestCredits)}
	}
	hits := make([][]Hit, len(r.Symbols))
	problems := make([][]rule.Problem, len(r.Symbols))
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(symbolFetches)
	for i, symbol := range r.Symbols {
		g.Go(func() error {
			data, err := s.load(ctx, symbol, days+1, r.Parsed.Indicators, r.Parsed.Fields)
			if err != nil {
				return err
			}
			if len(data.rejected) > 0 {
				return data.rejected[0] // the rule's own indicator is bad: say so
			}
			hits[i] = replay(r.Parsed, symbol, data)
			for _, topic := range slices.Sorted(maps.Keys(data.problems)) {
				problems[i] = append(problems[i], rule.Problem{Symbol: symbol, Reason: data.problems[topic]})
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, nil, err
	}
	return slices.Concat(hits...), slices.Concat(problems...), nil
}

// replay runs the condition over every candle; the first one only sets the
// starting state.
func replay(c *condition.Condition, symbol string, d *series) []Hit {
	if len(d.candles) == 0 {
		return nil
	}
	var st condition.State
	c.Step(dayEnv{d, 0}, &st)
	return stepFrom(c, symbol, d, &st, 1)
}

// stepFrom steps st over the candles from index from on, oldest first, and
// returns the firings.
func stepFrom(c *condition.Condition, symbol string, d *series, st *condition.State, from int) []Hit {
	var hits []Hit
	for i := from; i < len(d.candles); i++ {
		if fired, values := c.Step(dayEnv{d, i}, st); fired {
			hits = append(hits, Hit{Symbol: symbol, Date: d.candles[i].Date, Values: values})
		}
		st.LastDate = d.candles[i].Date
	}
	return hits
}

// series is what daily rules read for one symbol.
type series struct {
	candles    []market.Candle               // closed, oldest first
	indicators map[string]map[string]float64 // spec key → date → value; nil = the API refused the spec
	docs       map[string]any                // fundamentals endpoint → response; nil = no data for this symbol
	rejected   []error                       // the indicators the API refused
	problems   map[string]string             // problem topic → reason: what the API refused
}

// dayEnv is the condition.Env of one candle of a series.
type dayEnv struct {
	d *series
	i int
}

func (e dayEnv) Price() (float64, bool) { return e.d.candles[e.i].Close, true }

func (e dayEnv) Indicator(spec condition.IndicatorSpec) (float64, bool) {
	v, ok := e.d.indicators[spec.Key()][e.d.candles[e.i].Date]
	return v, ok
}

func (e dayEnv) Field(path string) (float64, bool) {
	endpoint, _, _ := strings.Cut(path, ".")
	return lookupField(e.d.docs[endpoint], path)
}

// load fetches symbol's last n closed daily candles, the indicators and the
// fundamentals endpoints of fields: one call each, however many rules read them.
// An indicator or endpoint the API refuses has no values, so only the rules
// that read it see no data, and its problem says why.
func (s *Service) load(ctx context.Context, symbol string, n int, specs []condition.IndicatorSpec, fields []string) (*series, error) {
	candles, err := s.src.TimeSeries(ctx, symbol, condition.DailyInterval, n)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", symbol, err)
	}
	d := &series{
		candles:    candles,
		indicators: map[string]map[string]float64{},
		docs:       map[string]any{},
		problems:   map[string]string{},
	}
	for _, spec := range specs {
		points, err := s.src.Indicator(ctx, symbol, spec.Name, spec.Interval, spec.Params, n)
		if market.Rejected(err) {
			d.indicators[spec.Key()] = nil // held, so it is not asked for again on every pass
			d.rejected = append(d.rejected, fmt.Errorf("%s %s: %w", symbol, spec.Name, err))
			d.problems[indicatorTopic(spec)] = fmt.Sprintf(
				"Twelve Data refused %s for this symbol: %v; comparisons on it are false", spec.Label(), err)
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("%s %s: %w", symbol, spec.Name, err)
		}
		byDate := make(map[string]float64, len(points))
		for _, p := range points {
			if v, ok := output(p, spec); ok {
				byDate[p.Datetime] = v
			}
		}
		d.indicators[spec.Key()] = byDate
	}
	for endpoint := range byEndpoint(fields) {
		doc, err := s.src.Fundamentals(ctx, endpoint, symbol)
		switch {
		case market.Rejected(err):
			doc = nil // no such data for this symbol (an ETF has no earnings): its fields are missing
			d.problems[fundamentalsTopic(endpoint)] = fmt.Sprintf(
				"Twelve Data has no %s data for this symbol: %v; comparisons on its fields are false", endpoint, err)
		case err != nil:
			return nil, fmt.Errorf("%s %s: %w", symbol, endpoint, err)
		}
		d.docs[endpoint] = doc
	}
	return d, nil
}

// output picks the value a rule reads from an indicator point: the named
// output, else the first line of the API's answer, as the spec says.
func output(p market.Point, spec condition.IndicatorSpec) (float64, bool) {
	name := spec.Output
	if name == "" {
		name = p.First
	}
	v, ok := p.Values[name]
	return v, ok
}

func byEndpoint(paths []string) map[string][]string {
	out := map[string][]string{}
	for _, p := range paths {
		endpoint, _, _ := strings.Cut(p, ".")
		out[endpoint] = append(out[endpoint], p)
	}
	return out
}

// lookupField reads "<endpoint>.<path>" from the endpoint's response. A
// number in the path is an array index. The path is tried from the
// response root, then under the key named like the endpoint, so both
// "earnings.earnings.0.surprise_prc" and
// "statistics.valuations_metrics.trailing_pe" resolve.
func lookupField(doc any, path string) (float64, bool) {
	parts := strings.Split(path, ".")
	endpoint, rest := parts[0], parts[1:]
	if v, ok := walk(doc, rest); ok {
		return v, true
	}
	if root, ok := doc.(map[string]any); ok {
		return walk(root[endpoint], rest)
	}
	return 0, false
}

func walk(node any, parts []string) (float64, bool) {
	for _, p := range parts {
		switch n := node.(type) {
		case map[string]any:
			node = n[p]
		case []any:
			i, err := strconv.Atoi(p)
			if err != nil || i < 0 || i >= len(n) {
				return 0, false
			}
			node = n[i]
		default:
			return 0, false
		}
	}
	switch v := node.(type) {
	case float64:
		return v, true
	case string:
		f, err := strconv.ParseFloat(v, 64)
		return f, err == nil
	}
	return 0, false
}
