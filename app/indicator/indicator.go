// Package indicator computes stream indicators incrementally, one closed
// candle at a time.
//
// Formulas, param defaults and the candle where the first value appears follow
// the Twelve Data API, which uses TA-Lib conventions. The seeding matters most
// for symbols with no warm-up: there it decides the value.
//
// An Indicator is not safe for concurrent use; one goroutine should own it.
package indicator

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
)

// Indicator is an incremental technical indicator fed one closed candle at a time.
type Indicator interface {
	// Add feeds the close of the next closed candle.
	Add(close float64)
	// Value returns one output; "" is the default (first) output.
	// ok is false until the indicator is ready, and for an unknown output.
	Value(output string) (float64, bool)
}

// MaxPeriod is the largest period the Twelve Data API accepts. It refuses
// any whole-number param outside 1 to MaxPeriod (checked 2026-12-12).
const MaxPeriod = 800

// MaxCandles is the most closed candles any indicator here needs before its
// first value: MACD at the largest periods, whose first value is at close
// slow+signal-1.
const MaxCandles = 2*MaxPeriod - 1

// kind describes one indicator: its outputs (the first is the default),
// its params with the Twelve Data defaults, its constructor, and how many
// closes it needs (see Need).
type kind struct {
	outputs  []string
	defaults map[string]string
	build    func(p paramSet) (Indicator, error)
	need     func(p paramSet) (int, error)
}

// registry holds every stream indicator. To add one, add its file and one line here.
var registry = map[string]kind{
	"sma":    {outputs: []string{"sma"}, defaults: map[string]string{"time_period": "9"}, build: newSMA, need: windowNeed(0)},
	"ema":    {outputs: []string{"ema"}, defaults: map[string]string{"time_period": "9"}, build: newEMA, need: emaNeed},
	"rsi":    {outputs: []string{"rsi"}, defaults: map[string]string{"time_period": "14"}, build: newRSI, need: rsiNeed},
	"roc":    {outputs: []string{"roc"}, defaults: map[string]string{"time_period": "9"}, build: newROC, need: windowNeed(1)},
	"macd":   {outputs: []string{"macd", "macd_signal", "macd_hist"}, defaults: map[string]string{"fast_period": "12", "slow_period": "26", "signal_period": "9"}, build: newMACD, need: macdNeed},
	"bbands": {outputs: []string{"upper_band", "middle_band", "lower_band"}, defaults: map[string]string{"time_period": "20", "sd": "2", "ma_type": "SMA"}, build: newBBands, need: windowNeed(0)},
}

// Supported reports whether name is a stream indicator.
func Supported(name string) bool {
	_, ok := registry[name]
	return ok
}

// Names lists the stream indicators, sorted.
func Names() []string {
	return slices.Sorted(maps.Keys(registry))
}

// Outputs lists the outputs of an indicator; the first is the default.
// It returns nil for an unknown name.
func Outputs(name string) []string {
	return slices.Clone(registry[name].outputs)
}

// New builds an indicator from its name and params, given as strings from the
// rule JSON. Missing params take the Twelve Data defaults.
// Every error says what to fix.
func New(name string, params map[string]string) (Indicator, error) {
	k, p, err := lookup(name, params)
	if err != nil {
		return nil, err
	}
	ind, err := k.build(p)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	return ind, nil
}

// Need returns how many closed candles to keep for an indicator: replayed
// from the oldest, they give its value as if all its history had been
// replayed. Window indicators need their window. EMA, RSI and MACD smooth
// over all their history, so they need enough candles after their seed that
// its weight is under 1e-4 (e^-9.21). It is at most MaxCandles: there the
// seed of a long EMA still weighs more, as before. Its errors are New's.
func Need(name string, params map[string]string) (int, error) {
	k, p, err := lookup(name, params)
	if err != nil {
		return 0, err
	}
	n, err := k.need(p)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", name, err)
	}
	return min(n, MaxCandles), nil
}

// lookup finds an indicator and checks its params, defaults filled in.
func lookup(name string, params map[string]string) (kind, paramSet, error) {
	k, ok := registry[name]
	if !ok {
		return kind{}, nil, fmt.Errorf("unknown indicator %q; use one of: %s",
			name, strings.Join(slices.Sorted(maps.Keys(registry)), ", "))
	}

	p := paramSet{"series_type": "close"}
	maps.Copy(p, k.defaults)
	allowed := slices.Sorted(maps.Keys(p))
	for _, key := range slices.Sorted(maps.Keys(params)) {
		if !slices.Contains(allowed, key) {
			return kind{}, nil, fmt.Errorf("%s: unknown param %q; use one of: %s",
				name, key, strings.Join(allowed, ", "))
		}
		p[key] = params[key]
	}
	if !strings.EqualFold(p["series_type"], "close") {
		return kind{}, nil, fmt.Errorf("%s: series_type %q is not supported on the stream; use \"close\"",
			name, p["series_type"])
	}
	return k, p, nil
}

// settle is how many closes after its seed an EMA with weight k = 2/(n+1)
// needs before the seed weighs under 1e-4: ceil(4.61*(n+1)).
func settle(n int) int { return (461*(n+1) + 99) / 100 }

// windowNeed is the need of a window over time_period closes plus extra.
func windowNeed(extra int) func(p paramSet) (int, error) {
	return func(p paramSet) (int, error) {
		n, err := p.period("time_period")
		return n + extra, err
	}
}

func emaNeed(p paramSet) (int, error) {
	n, err := p.period("time_period")
	return n + settle(n), err
}

// rsiNeed: Wilder's smoothing has weight 1/n, so the seed weighs under 1e-4
// after ceil(9.22*n) more closes.
func rsiNeed(p paramSet) (int, error) {
	n, err := p.period("time_period")
	return n + 1 + (922*n+99)/100, err
}

// macdNeed: the first signal value, then the slow EMA and the signal EMA settled.
func macdNeed(p paramSet) (int, error) {
	fast, err := p.period("fast_period")
	if err != nil {
		return 0, err
	}
	slow, err := p.period("slow_period")
	if err != nil {
		return 0, err
	}
	signal, err := p.period("signal_period")
	if err != nil {
		return 0, err
	}
	slow = max(fast, slow) // New swaps them
	return slow + signal - 1 + settle(slow) + settle(signal), nil
}

// paramSet holds an indicator's params as strings, defaults filled in.
type paramSet map[string]string

// period parses a whole number of candles from 1 to MaxPeriod.
func (p paramSet) period(key string) (int, error) {
	n, err := strconv.Atoi(p[key])
	if err != nil || n < 1 || n > MaxPeriod {
		return 0, fmt.Errorf("%s must be a whole number from 1 to %d, got %q", key, MaxPeriod, p[key])
	}
	return n, nil
}

// positive parses a finite number greater than 0.
func (p paramSet) positive(key string) (float64, error) {
	v, err := strconv.ParseFloat(p[key], 64)
	if err != nil || !(v > 0) || math.IsInf(v, 1) {
		return 0, fmt.Errorf("%s must be a number greater than 0, got %q", key, p[key])
	}
	return v, nil
}
