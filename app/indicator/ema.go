package indicator

// ema is the exponential moving average with k = 2/(n+1).
// As in TA-Lib, it is seeded with the SMA of the first n closes,
// so it has a value from the n-th close.
type ema struct {
	n     int
	k     float64
	count int     // closes seen, up to n
	sum   float64 // sum of the first n closes, for the seed
	value float64
}

func newEMA(p paramSet) (Indicator, error) {
	n, err := p.period("time_period")
	if err != nil {
		return nil, err
	}
	return newEMAOf(n), nil
}

func newEMAOf(n int) *ema {
	return &ema{n: n, k: 2 / float64(n+1)}
}

func (e *ema) Add(close float64) {
	if e.count < e.n {
		e.count++
		e.sum += close
		if e.count == e.n {
			e.value = e.sum / float64(e.n)
		}
		return
	}
	e.value += e.k * (close - e.value)
}

func (e *ema) ready() bool {
	return e.count == e.n
}

func (e *ema) Value(output string) (float64, bool) {
	if (output != "" && output != "ema") || !e.ready() {
		return 0, false
	}
	return e.value, true
}
