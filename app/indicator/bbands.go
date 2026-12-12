package indicator

import (
	"fmt"
	"math"
	"strings"
)

// bbands are Bollinger Bands: middle = SMA of the last n closes, and
// upper/lower = middle ± sd * the population standard deviation of those closes.
// They have values from the n-th close. Only ma_type SMA is supported.
type bbands struct {
	w                    *window
	sd                   float64
	upper, middle, lower float64
}

func newBBands(p paramSet) (Indicator, error) {
	n, err := p.period("time_period")
	if err != nil {
		return nil, err
	}
	sd, err := p.positive("sd")
	if err != nil {
		return nil, err
	}
	if !strings.EqualFold(p["ma_type"], "SMA") {
		return nil, fmt.Errorf("ma_type %q is not supported on the stream; use \"SMA\"", p["ma_type"])
	}
	return &bbands{w: newWindow(n), sd: sd}, nil
}

// Add updates the bands. The deviation is summed over the window (O(n) per
// candle), which stays exact even when the closes barely move.
func (b *bbands) Add(close float64) {
	b.w.add(close)
	if !b.w.full() {
		return
	}
	b.middle = b.w.mean()
	var sq float64
	for _, x := range b.w.vals {
		d := x - b.middle
		sq += d * d
	}
	dev := b.sd * math.Sqrt(sq/float64(len(b.w.vals)))
	b.upper, b.lower = b.middle+dev, b.middle-dev
}

func (b *bbands) Value(output string) (float64, bool) {
	if !b.w.full() {
		return 0, false
	}
	switch output {
	case "", "upper_band":
		return b.upper, true
	case "middle_band":
		return b.middle, true
	case "lower_band":
		return b.lower, true
	}
	return 0, false
}
