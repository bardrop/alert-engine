package indicator

import (
	"math"
	"math/rand/v2"
	"strconv"
	"testing"
)

// Need is how many closed candles the engine keeps for an indicator. On a
// long random walk, the value from the last Need closes must match the value
// from the whole walk: the older candles move it by under 1e-4 of the price
// (rsi: under 0.01 points).
func TestNeedKeepsTheValueOfTheWholeHistory(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 11))
	walk := make([]float64, 12000)
	p := 100.0
	for i := range walk {
		p *= 1 + 0.01*(2*rng.Float64()-1)
		walk[i] = p
	}
	period := func(n int) map[string]string { return map[string]string{"time_period": strconv.Itoa(n)} }
	macd := func(fast, slow, signal int) map[string]string {
		return map[string]string{"fast_period": strconv.Itoa(fast), "slow_period": strconv.Itoa(slow), "signal_period": strconv.Itoa(signal)}
	}
	cases := []struct {
		name   string
		params map[string]string
	}{
		{"sma", period(1)}, {"sma", period(20)}, {"sma", period(800)},
		{"bbands", period(20)}, {"bbands", period(300)},
		{"roc", period(1)}, {"roc", period(9)}, {"roc", period(800)},
		{"ema", period(1)}, {"ema", period(9)}, {"ema", period(50)}, {"ema", period(200)}, {"ema", period(280)},
		{"rsi", period(2)}, {"rsi", period(14)}, {"rsi", period(50)}, {"rsi", period(150)},
		{"macd", nil}, {"macd", macd(5, 35, 5)}, {"macd", macd(60, 20, 30)},
	}
	for _, c := range cases {
		need, err := Need(c.name, c.params)
		if err != nil {
			t.Fatalf("%s%v: %v", c.name, c.params, err)
		}
		if need >= MaxCandles {
			t.Fatalf("%s%v: need %d is capped; pick params under the cap", c.name, c.params, need)
		}
		full, cut := replay(t, c.name, c.params, walk), replay(t, c.name, c.params, walk[len(walk)-need:])
		scale := walk[len(walk)-1]
		if c.name == "rsi" {
			scale = 100
		}
		for _, out := range Outputs(c.name) {
			want, _ := full.Value(out)
			got, ok := cut.Value(out)
			if !ok {
				t.Errorf("%s%v %s: no value from the last %d closes", c.name, c.params, out, need)
				continue
			}
			if d := math.Abs(got - want); d > 1e-4*scale {
				t.Errorf("%s%v %s: %v from the last %d closes, %v from all: off by %.3g of %v",
					c.name, c.params, out, got, need, want, d/scale, scale)
			}
		}
	}
}

func replay(t *testing.T, name string, params map[string]string, closes []float64) Indicator {
	t.Helper()
	ind, err := New(name, params)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range closes {
		ind.Add(c)
	}
	return ind
}

func TestNeedValues(t *testing.T) {
	cases := []struct {
		name   string
		params map[string]string
		want   int
	}{
		{"sma", nil, 9},
		{"sma", map[string]string{"time_period": "800"}, 800},
		{"bbands", nil, 20},
		{"roc", nil, 10},
		{"ema", nil, 9 + 47},         // 9 + ceil(4.61*10)
		{"rsi", nil, 15 + 130},       // 14+1 + ceil(9.22*14)
		{"macd", nil, 34 + 125 + 47}, // 26+9-1 + ceil(4.61*27) + ceil(4.61*10)
		{"macd", map[string]string{"fast_period": "26", "slow_period": "12"}, 34 + 125 + 47}, // swapped like New
		{"ema", map[string]string{"time_period": "800"}, MaxCandles},
		{"rsi", map[string]string{"time_period": "200"}, MaxCandles},
	}
	for _, c := range cases {
		got, err := Need(c.name, c.params)
		if err != nil || got != c.want {
			t.Errorf("Need(%s, %v) = %d, %v; want %d", c.name, c.params, got, err, c.want)
		}
	}
	if _, err := Need("vwap", nil); err == nil {
		t.Error("Need of an unknown indicator must fail")
	}
	if _, err := Need("sma", map[string]string{"time_period": "0"}); err == nil {
		t.Error("Need with a bad period must fail")
	}
}
