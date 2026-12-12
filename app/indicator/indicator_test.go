package indicator

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"
)

func TestSupportedAndOutputs(t *testing.T) {
	want := map[string][]string{
		"sma":    {"sma"},
		"ema":    {"ema"},
		"rsi":    {"rsi"},
		"roc":    {"roc"},
		"macd":   {"macd", "macd_signal", "macd_hist"},
		"bbands": {"upper_band", "middle_band", "lower_band"},
	}
	for name, outs := range want {
		if !Supported(name) {
			t.Errorf("Supported(%q) = false", name)
		}
		if got := Outputs(name); !slices.Equal(got, outs) {
			t.Errorf("Outputs(%q) = %v, want %v", name, got, outs)
		}
	}
	if len(registry) != len(want) {
		t.Errorf("registry has %d indicators, want %d", len(registry), len(want))
	}
	if Supported("vwap") || Outputs("vwap") != nil {
		t.Error("vwap must not be supported")
	}
	Outputs("macd")[0] = "changed"
	if Outputs("macd")[0] != "macd" {
		t.Error("Outputs must return a copy")
	}
}

func TestNewErrors(t *testing.T) {
	period := func(key, got string) string {
		return fmt.Sprintf("%s must be a whole number from 1 to 800, got %q", key, got)
	}
	tests := []struct {
		name   string
		params map[string]string
		want   string
	}{
		{"vwap", nil, `unknown indicator "vwap"; use one of: bbands, ema, macd, roc, rsi, sma`},
		{"sma", map[string]string{"period": "5"}, `sma: unknown param "period"; use one of: series_type, time_period`},
		{"bbands", map[string]string{"nbdevup": "2"}, `bbands: unknown param "nbdevup"; use one of: ma_type, sd, series_type, time_period`},
		{"macd", map[string]string{"time_period": "5"}, `macd: unknown param "time_period"; use one of: fast_period, series_type, signal_period, slow_period`},
		{"sma", map[string]string{"time_period": "0"}, "sma: " + period("time_period", "0")},
		{"ema", map[string]string{"time_period": "-3"}, "ema: " + period("time_period", "-3")},
		{"rsi", map[string]string{"time_period": "abc"}, "rsi: " + period("time_period", "abc")},
		{"roc", map[string]string{"time_period": "801"}, "roc: " + period("time_period", "801")},
		{"sma", map[string]string{"time_period": "2.5"}, "sma: " + period("time_period", "2.5")},
		{"sma", map[string]string{"time_period": ""}, "sma: " + period("time_period", "")},
		{"macd", map[string]string{"signal_period": "0"}, "macd: " + period("signal_period", "0")},
		{"bbands", map[string]string{"sd": "0"}, `bbands: sd must be a number greater than 0, got "0"`},
		{"bbands", map[string]string{"sd": "-1"}, `bbands: sd must be a number greater than 0, got "-1"`},
		{"bbands", map[string]string{"sd": "NaN"}, `bbands: sd must be a number greater than 0, got "NaN"`},
		{"bbands", map[string]string{"sd": "Inf"}, `bbands: sd must be a number greater than 0, got "Inf"`},
		{"bbands", map[string]string{"ma_type": "EMA"}, `bbands: ma_type "EMA" is not supported on the stream; use "SMA"`},
		{"rsi", map[string]string{"series_type": "open"}, `rsi: series_type "open" is not supported on the stream; use "close"`},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprint(tt.name, " ", tt.params), func(t *testing.T) {
			ind, err := New(tt.name, tt.params)
			if err == nil {
				t.Fatalf("got %T, want error %q", ind, tt.want)
			}
			if err.Error() != tt.want {
				t.Errorf("error:\n got %q\nwant %q", err, tt.want)
			}
		})
	}
}

func TestNewAcceptsValidParams(t *testing.T) {
	tests := []struct {
		name   string
		params map[string]string
	}{
		{"sma", map[string]string{"time_period": "800", "series_type": "close"}},
		{"ema", map[string]string{"time_period": "1"}},
		{"rsi", map[string]string{"series_type": "CLOSE"}},
		{"roc", nil},
		{"macd", map[string]string{"fast_period": "5", "slow_period": "35", "signal_period": "5"}},
		{"bbands", map[string]string{"time_period": "5", "sd": "2.5", "ma_type": "sma"}},
	}
	for _, tt := range tests {
		if _, err := New(tt.name, tt.params); err != nil {
			t.Errorf("New(%q, %v): %v", tt.name, tt.params, err)
		}
	}
}

// TestReadiness checks the first close with a value, the default output and
// unknown outputs, with the API default params.
func TestReadiness(t *testing.T) {
	tests := []struct {
		name   string
		params map[string]string
		need   int // closes before the first value
	}{
		{"sma", nil, 9},
		{"ema", nil, 9},
		{"rsi", nil, 15},    // n+1
		{"roc", nil, 10},    // n+1
		{"macd", nil, 34},   // slow+signal-1
		{"bbands", nil, 20}, // n
		{"macd", map[string]string{"fast_period": "3", "slow_period": "5", "signal_period": "4"}, 8},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprint(tt.name, " ", tt.params), func(t *testing.T) {
			ind, err := New(tt.name, tt.params)
			if err != nil {
				t.Fatal(err)
			}
			outs := Outputs(tt.name)
			for i := range tt.need {
				for _, out := range append([]string{""}, outs...) {
					if v, ok := ind.Value(out); ok {
						t.Fatalf("%q after %d closes: got %v, want no value before %d closes", out, i, v, tt.need)
					}
				}
				ind.Add(100 + float64(i%7))
			}
			for _, out := range append([]string{""}, outs...) {
				if _, ok := ind.Value(out); !ok {
					t.Errorf("%q: no value after %d closes", out, tt.need)
				}
			}
			def, _ := ind.Value("")
			first, _ := ind.Value(outs[0])
			if def != first {
				t.Errorf(`Value("") = %v, want the %q output %v`, def, outs[0], first)
			}
			if v, ok := ind.Value("bogus"); ok {
				t.Errorf(`Value("bogus") = %v, want ok=false`, v)
			}
		})
	}
}

// TestWindowedMatchesDirect runs long random streams (many ring laps) and
// compares sma, bbands and roc with a direct computation over the last closes.
func TestWindowedMatchesDirect(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for _, n := range []int{1, 2, 5, 20} {
		p := map[string]string{"time_period": fmt.Sprint(n)}
		s, _ := New("sma", p)
		b, _ := New("bbands", p)
		r, _ := New("roc", p)
		var closes []float64
		price := 1.08
		for i := range 5000 {
			price *= 1 + (rng.Float64()-0.5)*0.002
			closes = append(closes, price)
			s.Add(price)
			b.Add(price)
			r.Add(price)
			if i+1 < n {
				continue
			}
			last := closes[i+1-n:]
			var sum, sq float64
			for _, c := range last {
				sum += c
			}
			mean := sum / float64(n)
			for _, c := range last {
				sq += (c - mean) * (c - mean)
			}
			upper := mean + 2*math.Sqrt(sq/float64(n))
			checkClose(t, fmt.Sprintf("sma(%d) at %d", n, i), s, "", mean)
			checkClose(t, fmt.Sprintf("bbands(%d) at %d", n, i), b, "upper_band", upper)
			if i >= n {
				checkClose(t, fmt.Sprintf("roc(%d) at %d", n, i), r, "", (price/closes[i-n]-1)*100)
			}
		}
	}
}

func checkClose(t *testing.T, what string, ind Indicator, output string, want float64) {
	t.Helper()
	got, ok := ind.Value(output)
	if !ok || math.Abs(got-want) > 1e-9*math.Max(1, math.Abs(want)) {
		t.Fatalf("%s: got %v (ok=%v), want %v", what, got, ok, want)
	}
}

// The engine keeps MaxCandles closed candles per series. Every indicator at
// its largest periods must give all its outputs within that many closes, or
// it would not be ready again after a restart.
func TestReadyWithinMaxCandles(t *testing.T) {
	for _, name := range Names() {
		params := map[string]string{}
		for key := range registry[name].defaults {
			if strings.HasSuffix(key, "_period") {
				params[key] = strconv.Itoa(MaxPeriod)
			}
		}
		ind, err := New(name, params)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		for i := range MaxCandles {
			ind.Add(100 + float64(i%7))
		}
		for _, out := range registry[name].outputs {
			if _, ok := ind.Value(out); !ok {
				t.Errorf("%s%v: %s not ready after %d closes", name, params, out, MaxCandles)
			}
		}
	}
}
