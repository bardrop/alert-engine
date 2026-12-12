package indicator

// macd is the MACD line EMA(fast) - EMA(slow), its signal line (the EMA of the
// MACD line over signal_period) and the histogram MACD - signal.
//
// It follows TA-Lib, like the API:
//   - Both EMAs give their first value at the slow-th close: the fast EMA skips
//     the first slow-fast closes and is seeded with the SMA of the next fast ones.
//   - All three outputs appear together, from the (slow+signal-1)-th close.
//   - If slow_period < fast_period, the two are swapped.
type macd struct {
	fast, slow, signal *ema
	skip               int // closes the fast EMA still has to skip
}

func newMACD(p paramSet) (Indicator, error) {
	fast, err := p.period("fast_period")
	if err != nil {
		return nil, err
	}
	slow, err := p.period("slow_period")
	if err != nil {
		return nil, err
	}
	signal, err := p.period("signal_period")
	if err != nil {
		return nil, err
	}
	if slow < fast {
		fast, slow = slow, fast
	}
	return &macd{
		fast:   newEMAOf(fast),
		slow:   newEMAOf(slow),
		signal: newEMAOf(signal),
		skip:   slow - fast,
	}, nil
}

func (m *macd) Add(close float64) {
	m.slow.Add(close)
	if m.skip > 0 {
		m.skip--
		return
	}
	m.fast.Add(close)
	if m.slow.ready() { // the fast EMA is ready at the same close
		m.signal.Add(m.fast.value - m.slow.value)
	}
}

func (m *macd) Value(output string) (float64, bool) {
	if !m.signal.ready() {
		return 0, false
	}
	line := m.fast.value - m.slow.value
	switch output {
	case "", "macd":
		return line, true
	case "macd_signal":
		return m.signal.value, true
	case "macd_hist":
		return line - m.signal.value, true
	}
	return 0, false
}
