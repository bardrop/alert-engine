package engine

import (
	"time"

	"github.com/bardrop/alert-engine/app/condition"
	"github.com/bardrop/alert-engine/app/indicator"
)

// maxCandles is the closed-candle history kept per (symbol, interval): it
// bounds memory and is enough to warm up any indicator period we take.
const maxCandles = 500

type candle struct {
	start time.Time
	close float64
}

// series is one interval of one symbol: candles built from ticks, and the
// indicators fed by their closes. One indicator instance serves every rule
// that reads the same (name, params).
type series struct {
	interval string
	d        time.Duration
	open     *candle  // being built; nil before the first tick
	closed   []candle // oldest first, at most maxCandles
	inds     map[string]*instance

	// What the next commit must write.
	added   []candle // closed since the last commit
	trimmed bool     // the oldest candles were dropped
	rewrite bool     // the history was replaced (warm-up)
}

type instance struct {
	spec condition.IndicatorSpec
	ind  indicator.Indicator
}

// instanceKey names an indicator instance: the spec without its output, as
// all outputs come from one instance.
func instanceKey(spec condition.IndicatorSpec) string {
	spec.Output = ""
	return spec.Key()
}

// add applies a tick. A tick in a later bucket closes the open candle at its
// last price; buckets are aligned to UTC on tick time, never the wall clock.
func (sr *series) add(t time.Time, price float64) {
	bucket := t.Truncate(sr.d)
	switch {
	case sr.open == nil:
		sr.open = &candle{start: bucket, close: price}
	case bucket.After(sr.open.start):
		sr.push(*sr.open)
		sr.open = &candle{start: bucket, close: price}
	default:
		sr.open.close = price
	}
}

// push appends a closed candle and feeds it to the indicators.
func (sr *series) push(c candle) {
	sr.closed = append(sr.closed, c)
	if len(sr.closed) > maxCandles {
		sr.closed = sr.closed[len(sr.closed)-maxCandles:]
		sr.trimmed = true
	}
	for _, in := range sr.inds {
		in.ind.Add(c.close)
	}
	sr.added = append(sr.added, c)
}

// ensure adds an indicator instance for spec, replaying the history so it
// is as warm as the candles allow. Specs are validated when a rule is
// created, so New cannot fail here for a stored rule.
func (sr *series) ensure(spec condition.IndicatorSpec) error {
	key := instanceKey(spec)
	if sr.inds[key] != nil {
		return nil
	}
	in, err := newInstance(spec, sr.closed)
	if err != nil {
		return err
	}
	sr.inds[key] = in
	return nil
}

func newInstance(spec condition.IndicatorSpec, history []candle) (*instance, error) {
	ind, err := indicator.New(spec.Name, spec.Params)
	if err != nil {
		return nil, err
	}
	for _, c := range history {
		ind.Add(c.close)
	}
	return &instance{spec: spec, ind: ind}, nil
}

// warm replaces the history with candles from the API: they are the
// reference for everything before the open candle. Closed candles built
// here that are newer than the API's last one are kept. Indicators are
// rebuilt on the new history.
func (sr *series) warm(api []candle) error {
	var hist []candle
	for _, c := range api {
		if sr.open == nil || c.start.Before(sr.open.start) {
			hist = append(hist, c)
		}
	}
	if len(hist) > 0 {
		newest := hist[len(hist)-1].start
		for _, c := range sr.closed {
			if c.start.After(newest) {
				hist = append(hist, c)
			}
		}
	} else {
		hist = sr.closed
	}
	sr.closed = hist[max(0, len(hist)-maxCandles):]
	for key, in := range sr.inds {
		fresh, err := newInstance(in.spec, sr.closed)
		if err != nil {
			return err
		}
		sr.inds[key] = fresh
	}
	sr.rewrite, sr.added, sr.trimmed = true, nil, false
	return nil
}

func (sr *series) committed() {
	sr.added, sr.trimmed, sr.rewrite = sr.added[:0], false, false
}
