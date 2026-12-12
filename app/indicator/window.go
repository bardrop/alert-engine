package indicator

// window holds the last n values in a ring buffer, with their running sum.
type window struct {
	vals  []float64
	next  int // slot for the next value; once full, it holds the oldest value
	count int // values held, up to len(vals)
	sum   float64
}

func newWindow(n int) *window {
	return &window{vals: make([]float64, n)}
}

// add appends v and drops the oldest value once the window is full.
func (w *window) add(v float64) {
	if w.full() {
		w.sum -= w.vals[w.next]
	} else {
		w.count++
	}
	w.vals[w.next] = v
	w.sum += v
	w.next++
	if w.next == len(w.vals) {
		w.next = 0
		// Sum again once per lap, so rounding errors of the running sum
		// cannot build up over a long stream.
		w.sum = 0
		for _, x := range w.vals {
			w.sum += x
		}
	}
}

func (w *window) full() bool {
	return w.count == len(w.vals)
}

// mean is the mean of a full window.
func (w *window) mean() float64 {
	return w.sum / float64(len(w.vals))
}

// oldest is the oldest value of a full window.
func (w *window) oldest() float64 {
	return w.vals[w.next]
}
