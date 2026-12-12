package indicator

// roc is the rate of change in percent: (close / close n candles ago - 1) * 100.
// It has a value from the (n+1)-th close. As in TA-Lib, it is 0 when the old close is 0.
type roc struct {
	w    *window // the last n+1 closes
	last float64
}

func newROC(p paramSet) (Indicator, error) {
	n, err := p.period("time_period")
	if err != nil {
		return nil, err
	}
	return &roc{w: newWindow(n + 1)}, nil
}

func (r *roc) Add(close float64) {
	r.w.add(close)
	r.last = close
}

func (r *roc) Value(output string) (float64, bool) {
	if (output != "" && output != "roc") || !r.w.full() {
		return 0, false
	}
	old := r.w.oldest()
	if old == 0 {
		return 0, true
	}
	return (r.last/old - 1) * 100, true
}
