package indicator

import (
	"math"
	"testing"
)

// none marks a step where the indicator must not have a value yet.
var none = math.NaN()

// MACD(fast 2, slow 3, signal 2) on closes 1, 2, 4, 8, 16, by hand:
//   - slow EMA(3), k = 1/2: seed SMA(1, 2, 4) = 7/3 at the 3rd close, then 31/6, 127/12.
//   - fast EMA(2), k = 2/3: skips the 1st close (slow-fast = 1), seed SMA(2, 4) = 3
//     at the 3rd close, then 19/3, 115/9.
//   - MACD line: 2/3, 7/6, 79/36.
//   - signal EMA(2), k = 2/3: seed SMA(2/3, 7/6) = 11/12 at the 4th close, then 191/108.
//   - hist: 7/6 - 11/12 = 1/4, then 79/36 - 191/108 = 23/54.
//
// No output before the 4th close (slow+signal-1), though the MACD line exists at the 3rd.
var (
	macdParams  = map[string]string{"fast_period": "2", "slow_period": "3", "signal_period": "2"}
	macdSwapped = map[string]string{"fast_period": "3", "slow_period": "2", "signal_period": "2"}
	macdCloses  = []float64{1, 2, 4, 8, 16}
)

func TestHandComputed(t *testing.T) {
	tests := []struct {
		name   string
		ind    string
		params map[string]string
		output string
		closes []float64
		want   []float64 // value after each close
	}{
		{
			name:   "sma(3) is the mean of the last 3 closes",
			ind:    "sma",
			params: map[string]string{"time_period": "3"},
			closes: []float64{1, 2, 3, 4, 5},
			want:   []float64{none, none, 2, 3, 4},
		},
		{
			// k = 2/(3+1) = 0.5. Seed = SMA(1, 2, 3) = 2.
			// Then 2 + 0.5*(6-2) = 4, and 4 + 0.5*(0-4) = 2.
			name:   "ema(3) is seeded with the sma of the first 3 closes",
			ind:    "ema",
			params: map[string]string{"time_period": "3"},
			closes: []float64{1, 2, 3, 6, 0},
			want:   []float64{none, none, 2, 4, 2},
		},
		{
			// Changes: +1, -0.5, +1, 0, -1.
			// First averages: gain 1/2 = 0.5, loss 0.5/2 = 0.25 -> 100*0.5/0.75 = 200/3.
			// +1: gain (0.5+1)/2 = 0.75, loss (0.25+0)/2 = 0.125 -> 100*0.75/0.875 = 600/7.
			//  0: gain 0.375, loss 0.0625 -> the same 600/7.
			// -1: gain 0.1875, loss (0.0625+1)/2 = 0.53125 -> 100*0.1875/0.71875 = 600/23.
			name:   "rsi(2) uses Wilder smoothing",
			ind:    "rsi",
			params: map[string]string{"time_period": "2"},
			closes: []float64{10, 11, 10.5, 11.5, 11.5, 10.5},
			want:   []float64{none, none, 200.0 / 3, 600.0 / 7, 600.0 / 7, 600.0 / 23},
		},
		{
			name:   "rsi is 0 when the closes never change",
			ind:    "rsi",
			params: map[string]string{"time_period": "2"},
			closes: []float64{5, 5, 5, 5},
			want:   []float64{none, none, 0, 0},
		},
		{
			// Mean 5. Squared deviations 9+1+1+1+0+0+4+16 = 32.
			// Population variance 32/8 = 4, std 2 (the sample std would be 2.14).
			// sd defaults to 2: upper = 5 + 2*2 = 9.
			name:   "bbands upper uses the population std",
			ind:    "bbands",
			params: map[string]string{"time_period": "8"},
			output: "upper_band",
			closes: []float64{2, 4, 4, 4, 5, 5, 7, 9},
			want:   []float64{none, none, none, none, none, none, none, 9},
		},
		{
			name:   "bbands middle is the sma",
			ind:    "bbands",
			params: map[string]string{"time_period": "8"},
			output: "middle_band",
			closes: []float64{2, 4, 4, 4, 5, 5, 7, 9},
			want:   []float64{none, none, none, none, none, none, none, 5},
		},
		{
			name:   "bbands lower with sd 1.5",
			ind:    "bbands",
			params: map[string]string{"time_period": "8", "sd": "1.5"},
			output: "lower_band",
			closes: []float64{2, 4, 4, 4, 5, 5, 7, 9},
			want:   []float64{none, none, none, none, none, none, none, 2},
		},
		{
			// (121/100 - 1)*100 = 21, then (99/110 - 1)*100 = -10.
			name:   "roc(2) compares with the close 2 candles ago",
			ind:    "roc",
			params: map[string]string{"time_period": "2"},
			closes: []float64{100, 110, 121, 99},
			want:   []float64{none, none, 21, -10},
		},
		{
			name:   "roc is 0 when the old close is 0",
			ind:    "roc",
			params: map[string]string{"time_period": "2"},
			closes: []float64{0, 5, 7},
			want:   []float64{none, none, 0},
		},
		{
			name:   "macd line",
			ind:    "macd",
			params: macdParams,
			output: "macd",
			closes: macdCloses,
			want:   []float64{none, none, none, 7.0 / 6, 79.0 / 36},
		},
		{
			name:   "macd signal",
			ind:    "macd",
			params: macdParams,
			output: "macd_signal",
			closes: macdCloses,
			want:   []float64{none, none, none, 11.0 / 12, 191.0 / 108},
		},
		{
			name:   "macd hist",
			ind:    "macd",
			params: macdParams,
			output: "macd_hist",
			closes: macdCloses,
			want:   []float64{none, none, none, 1.0 / 4, 23.0 / 54},
		},
		{
			name:   "macd swaps fast and slow like the API",
			ind:    "macd",
			params: macdSwapped,
			closes: macdCloses,
			want:   []float64{none, none, none, 7.0 / 6, 79.0 / 36},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ind, err := New(tt.ind, tt.params)
			if err != nil {
				t.Fatal(err)
			}
			for i, c := range tt.closes {
				ind.Add(c)
				got, ok := ind.Value(tt.output)
				want := tt.want[i]
				switch {
				case math.IsNaN(want) && ok:
					t.Errorf("after %d closes: got %v, want no value yet", i+1, got)
				case !math.IsNaN(want) && !ok:
					t.Errorf("after %d closes: no value, want %v", i+1, want)
				case ok && math.Abs(got-want) > 1e-9*math.Max(1, math.Abs(want)):
					t.Errorf("after %d closes: got %v, want %v", i+1, got, want)
				}
			}
		})
	}
}
