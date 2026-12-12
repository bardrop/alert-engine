package indicator

// sma is the simple moving average: the mean of the last n closes.
// It has a value from the n-th close.
type sma struct {
	w *window
}

func newSMA(p paramSet) (Indicator, error) {
	n, err := p.period("time_period")
	if err != nil {
		return nil, err
	}
	return &sma{w: newWindow(n)}, nil
}

func (s *sma) Add(close float64) {
	s.w.add(close)
}

func (s *sma) Value(output string) (float64, bool) {
	if (output != "" && output != "sma") || !s.w.full() {
		return 0, false
	}
	return s.w.mean(), true
}
