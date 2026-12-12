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
// its params with the Twelve Data defaults, and its constructor.
type kind struct {
	outputs  []string
	defaults map[string]string
	build    func(p paramSet) (Indicator, error)
}

// registry holds every stream indicator. To add one, add its file and one line here.
var registry = map[string]kind{
	"sma":    {outputs: []string{"sma"}, defaults: map[string]string{"time_period": "9"}, build: newSMA},
	"ema":    {outputs: []string{"ema"}, defaults: map[string]string{"time_period": "9"}, build: newEMA},
	"rsi":    {outputs: []string{"rsi"}, defaults: map[string]string{"time_period": "14"}, build: newRSI},
	"roc":    {outputs: []string{"roc"}, defaults: map[string]string{"time_period": "9"}, build: newROC},
	"macd":   {outputs: []string{"macd", "macd_signal", "macd_hist"}, defaults: map[string]string{"fast_period": "12", "slow_period": "26", "signal_period": "9"}, build: newMACD},
	"bbands": {outputs: []string{"upper_band", "middle_band", "lower_band"}, defaults: map[string]string{"time_period": "20", "sd": "2", "ma_type": "SMA"}, build: newBBands},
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
	k, ok := registry[name]
	if !ok {
		return nil, fmt.Errorf("unknown indicator %q; use one of: %s",
			name, strings.Join(slices.Sorted(maps.Keys(registry)), ", "))
	}

	p := paramSet{"series_type": "close"}
	maps.Copy(p, k.defaults)
	allowed := slices.Sorted(maps.Keys(p))
	for _, key := range slices.Sorted(maps.Keys(params)) {
		if !slices.Contains(allowed, key) {
			return nil, fmt.Errorf("%s: unknown param %q; use one of: %s",
				name, key, strings.Join(allowed, ", "))
		}
		p[key] = params[key]
	}
	if !strings.EqualFold(p["series_type"], "close") {
		return nil, fmt.Errorf("%s: series_type %q is not supported on the stream; use \"close\"",
			name, p["series_type"])
	}

	ind, err := k.build(p)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	return ind, nil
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
