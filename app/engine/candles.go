package engine

import (
	"slices"
	"time"

	"github.com/bardrop/alert-engine/app/condition"
	"github.com/bardrop/alert-engine/app/indicator"
)

// maxCandles is the closed-candle history kept per (symbol, interval): it
// bounds memory, and every indicator we accept is ready within it, so it is
// ready again right after a restart.
const maxCandles = indicator.MaxCandles

type candle struct {
	start time.Time
	close float64
	last  time.Time // the time that set close, saved with the candle; zero if unknown (from the API)
}

// lastMinute is the minute that set the close. If unknown, it is the bucket's
// final minute, so a late price for an earlier minute cannot overwrite it.
func (c candle) lastMinute(d time.Duration) time.Time {
	if c.last.IsZero() {
		return c.start.Add(d - time.Minute)
	}
	return c.last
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

// add puts the price of minute m in its candle. Buckets are aligned to UTC
// on the minute, never the wall clock. A later bucket closes the open candle
// at its last price. In any candle, a price for an earlier minute than the
// one that set the close changes nothing. A bucket before the open one is a
// correction to a closed candle: add reports whether it changed the history.
func (sr *series) add(m time.Time, price float64) (corrected bool) {
	bucket := m.Truncate(sr.d)
	switch {
	case sr.open != nil && bucket.Equal(sr.open.start):
		if !m.Before(sr.open.last) {
			sr.open.close, sr.open.last = price, m
		}
	case sr.open != nil && bucket.After(sr.open.start):
		sr.push(*sr.open)
		sr.open = &candle{start: bucket, close: price, last: m}
	case sr.open == nil && (len(sr.closed) == 0 || bucket.After(sr.closed[len(sr.closed)-1].start)):
		sr.open = &candle{start: bucket, close: price, last: m}
	default:
		return sr.correct(bucket, m, price)
	}
	return false
}

// correct sets the close of the closed candle in bucket from a late price
// for minute m, or fills the gap if that bucket has no candle. When the
// history changes, the indicators are rebuilt on it and the candle is saved
// again.
func (sr *series) correct(bucket, m time.Time, price float64) bool {
	i, found := slices.BinarySearchFunc(sr.closed, bucket, func(c candle, t time.Time) int {
		return c.start.Compare(t)
	})
	var c candle
	switch {
	case found:
		if m.Before(sr.closed[i].lastMinute(sr.d)) {
			return false
		}
		sr.closed[i].last = m
		if sr.closed[i].close == price {
			return false
		}
		sr.closed[i].close = price
		c = sr.closed[i]
	case i == 0 && len(sr.closed) >= maxCandles:
		return false // older than the history we keep
	default:
		c = candle{start: bucket, close: price, last: m}
		sr.closed = slices.Insert(sr.closed, i, c)
		if len(sr.closed) > maxCandles {
			sr.closed = sr.closed[1:]
			sr.trimmed = true
		}
	}
	sr.added = append(sr.added, c)
	sr.rebuild()
	return true
}

// push appends a closed candle and feeds it to the indicators. Past
// maxCandles the oldest candle goes, and the indicators are rebuilt on what
// is kept: a restart rebuilds them from the saved candles, so the running
// ones must not remember more, or an EMA would read differently after it.
func (sr *series) push(c candle) {
	sr.closed = append(sr.closed, c)
	sr.added = append(sr.added, c)
	if len(sr.closed) > maxCandles {
		sr.closed = sr.closed[len(sr.closed)-maxCandles:]
		sr.trimmed = true
		sr.rebuild()
		return
	}
	for _, in := range sr.inds {
		in.ind.Add(c.close)
	}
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
// reference for every bucket they cover. If they cover the open candle's
// bucket, that candle is stale (saved before a restart) and is dropped. Closed
// candles built here that are newer than the API's last one are kept.
func (sr *series) warm(api []candle) {
	if len(api) > 0 && sr.open != nil && !api[len(api)-1].start.Before(sr.open.start) {
		sr.open = nil
	}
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
	sr.rebuild()
	sr.rewrite, sr.added, sr.trimmed = true, nil, false
}

// rebuild replays the history into new indicator instances, after a change
// that is not at its end. Each spec was built before, so it cannot fail now.
func (sr *series) rebuild() {
	for key, in := range sr.inds {
		if fresh, err := newInstance(in.spec, sr.closed); err == nil {
			sr.inds[key] = fresh
		}
	}
}

func (sr *series) committed() {
	sr.added, sr.trimmed, sr.rewrite = sr.added[:0], false, false
}
