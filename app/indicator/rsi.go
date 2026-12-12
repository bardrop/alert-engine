package indicator

// rsi is Wilder's relative strength index. The first average gain and loss
// are plain means of the first n changes. After that each one is smoothed:
// avg = (avg*(n-1) + current) / n. It has a value from the (n+1)-th close.
//
// As in TA-Lib, RSI = 100 * gain / (gain + loss), and 0 when there was no change at all.
type rsi struct {
	n          int
	count      int // closes seen, up to n+1
	prev       float64
	gain, loss float64 // sums of the first changes, then the averages
}

func newRSI(p paramSet) (Indicator, error) {
	n, err := p.period("time_period")
	if err != nil {
		return nil, err
	}
	return &rsi{n: n}, nil
}

func (r *rsi) Add(close float64) {
	change := close - r.prev
	r.prev = close
	var gain, loss float64
	if change < 0 {
		loss = -change
	} else {
		gain = change
	}

	n := float64(r.n)
	switch {
	case r.count == 0: // the first close has no change yet
		r.count++
	case r.count < r.n:
		r.count++
		r.gain += gain
		r.loss += loss
	case r.count == r.n: // the n-th change: the first averages
		r.count++
		r.gain = (r.gain + gain) / n
		r.loss = (r.loss + loss) / n
	default:
		r.gain = (r.gain*(n-1) + gain) / n
		r.loss = (r.loss*(n-1) + loss) / n
	}
}

func (r *rsi) Value(output string) (float64, bool) {
	if (output != "" && output != "rsi") || r.count <= r.n {
		return 0, false
	}
	if r.gain+r.loss == 0 {
		return 0, true
	}
	return 100 * (r.gain / (r.gain + r.loss)), true
}
