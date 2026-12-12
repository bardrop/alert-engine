package engine

import (
	"cmp"
	"slices"
	"time"

	"github.com/bardrop/alert-engine/app/condition"
	"github.com/bardrop/alert-engine/app/indicator"
)

// maxCandles is the most closed candles a series keeps: every indicator we
// accept is ready within it, so it is ready again right after a restart. An
// EVAL: series keeps all of it; a live one keeps what its indicators need.
const maxCandles = indicator.MaxCandles

// growStep is how many candles a series' array grows by until it is full.
const growStep = blockLen

// candle is one bucket of a series: three 8-byte numbers, 24 B.
type candle struct {
	start int64 // unix nanoseconds of the bucket's start
	close float64
	last  int64 // unix nanoseconds of the minute that set close, saved with the candle; 0 if unknown (from the API)
}

// lastMinute is the minute that set the close. If unknown, it is the bucket's
// final minute, so a late price for an earlier minute cannot overwrite it.
func (c candle) lastMinute(d time.Duration) int64 {
	if c.last == 0 {
		return c.start + int64(d-time.Minute)
	}
	return c.last
}

// series is one interval of one symbol: candles built from ticks, and the
// indicators fed by their closes. One indicator instance serves every rule
// that reads the same (name, params).
type series struct {
	interval string
	d        time.Duration
	keep     int      // the most closed candles it keeps
	warmed   int      // candles asked by the warm-up applied last; resize caps it at keep
	open     *candle  // being built; nil before the first tick
	closed   []candle // oldest first; once full, an array of exactly keep
	inds     map[string]*instance

	// What the next commit must write.
	added   []candle // closed since the last commit
	trimmed bool     // the oldest candles were dropped
	rewrite bool     // the history was replaced (warm-up)

	// Where the warm-up meets the live candles, in this process (see gap).
	liveFrom  int64     // start of the bucket of the first live tick; 0 before it
	fetched   int64     // unix ns when the warm-up applied last was fetched; 0 before one lands
	landed    time.Time // when the warm-up applied last came in, by the real clock: refills wait refillWait after it
	apiEnd    int64     // start of the newest candle that warm-up had
	refills   int       // warm-ups asked again for the gap found last
	refilling bool      // one of them is on its way
	accepted  bool      // the gap stayed after maxRefills: indicators read across it
	restored  bool      // its candles came from the database, and no warm-up landed or gave up since
	fetching  int       // warm-ups of it on their way: started, and not landed or given up
}

type instance struct {
	spec  condition.IndicatorSpec
	need  int // closed candles it needs: indicator.Need
	ind   indicator.Indicator
	ready bool // it was full once; it stays so (see full)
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
	bucket, at := m.Truncate(sr.d).UnixNano(), m.UnixNano()
	switch {
	case sr.open != nil && bucket == sr.open.start:
		if at >= sr.open.last {
			sr.open.close, sr.open.last = price, at
		}
	case sr.open != nil && bucket > sr.open.start:
		sr.push(*sr.open)
		*sr.open = candle{start: bucket, close: price, last: at}
	case sr.open == nil && (len(sr.closed) == 0 || bucket > sr.closed[len(sr.closed)-1].start):
		sr.open = &candle{start: bucket, close: price, last: at}
	default:
		return sr.correct(bucket, at, price)
	}
	return false
}

// correct sets the close of the closed candle in bucket from a late price
// for minute at, or fills the gap if that bucket has no candle. When the
// history changes, the indicators are rebuilt on it and the candle is saved
// again.
func (sr *series) correct(bucket, at int64, price float64) bool {
	i, found := slices.BinarySearchFunc(sr.closed, bucket, func(c candle, t int64) int {
		return cmp.Compare(c.start, t)
	})
	var c candle
	switch {
	case found:
		if at < sr.closed[i].lastMinute(sr.d) {
			return false
		}
		sr.closed[i].last = at
		if sr.closed[i].close == price {
			return false
		}
		sr.closed[i].close = price
		c = sr.closed[i]
	case i == 0 && len(sr.closed) >= sr.keep:
		return false // older than the history we keep
	case len(sr.closed) >= sr.keep: // full: the oldest goes, in place
		c = candle{start: bucket, close: price, last: at}
		copy(sr.closed[:i-1], sr.closed[1:i])
		sr.closed[i-1] = c
		sr.trimmed = true
	default:
		c = candle{start: bucket, close: price, last: at}
		sr.room()
		sr.closed = slices.Insert(sr.closed, i, c)
	}
	sr.added = append(sr.added, c)
	sr.rebuild()
	return true
}

// push appends a closed candle and feeds it to the indicators. When the
// series is full the oldest candle goes, and the indicators are rebuilt on
// what is kept: a restart rebuilds them from the saved candles, so the
// running ones must not remember more, or an EMA would read differently
// after it.
func (sr *series) push(c candle) {
	sr.added = append(sr.added, c)
	if len(sr.closed) >= sr.keep {
		copy(sr.closed, sr.closed[1:])
		sr.closed[len(sr.closed)-1] = c
		sr.trimmed = true
		sr.rebuild()
		return
	}
	sr.room()
	sr.closed = append(sr.closed, c)
	for _, in := range sr.inds {
		in.ind.Add(c.close)
	}
}

// room makes the array big enough for one more candle. It grows by
// growStep, up to keep, so a growing series has less than growStep spare
// and a full one none.
func (sr *series) room() {
	if len(sr.closed) < cap(sr.closed) {
		return
	}
	grown := make([]candle, len(sr.closed), min(len(sr.closed)+growStep, sr.keep))
	copy(grown, sr.closed)
	sr.closed = grown
}

// resize sets how many closed candles the series keeps, at least 1. Past
// that, the oldest go, into an array of exactly that size, and the
// indicators are rebuilt on what is left. It reports how many went.
func (sr *series) resize(n int) int {
	sr.keep = max(n, 1)
	sr.warmed = min(sr.warmed, sr.keep)
	cut := len(sr.closed) - sr.keep
	if cut <= 0 {
		return 0
	}
	kept := make([]candle, sr.keep)
	copy(kept, sr.closed[cut:])
	sr.closed = kept
	sr.trimmed = true
	sr.rebuild()
	return cut
}

// need is the most closed candles an indicator of the series needs, at
// least 1.
func (sr *series) need() int {
	n := 1
	for _, in := range sr.inds {
		n = max(n, in.need)
	}
	return n
}

// full reports whether the series holds the history in needs: that many
// closed candles, or a landed warm-up that asked for that many (the API may
// have fewer). Before that, a live indicator is seeded too recently to match
// the API, so it gives no value. A landed warm-up counts only once a live
// candle shows it has no gap before it. Once full, an instance stays so: a
// missing value reads as false, so a value that went and came back would
// fire a level rule twice. The engine saves which instances are ready, and
// a restart marks those again (see Engine.Load).
func (sr *series) full(in *instance) bool {
	if !in.ready {
		in.ready = !sr.unsure() && sr.counts(in)
	}
	return in.ready
}

// counts reports whether the series has the candles in needs, by number
// alone.
func (sr *series) counts(in *instance) bool {
	return len(sr.closed) >= in.need || sr.warmed >= in.need
}

// readyKeys names the instances that are ready, sorted.
func (sr *series) readyKeys() []string {
	var keys []string
	for key, in := range sr.inds {
		if in.ready {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	return keys
}

// unsure reports whether the history may lack candles: candles loaded from
// the database that no warm-up checked yet (a hole may have been open at the
// kill, or the downtime made one), a warm-up that landed but no live candle
// came yet to show where it ends, or an open gap.
func (sr *series) unsure() bool {
	if sr.restored {
		return true
	}
	if sr.fetched == 0 || sr.accepted {
		return false
	}
	if sr.liveFrom == 0 {
		return true
	}
	_, _, ok := sr.gap()
	return ok
}

// gap returns the span [from, to) of the buckets after the API's newest
// candle and before the first live one that the series holds no candle for:
// the REST API was behind the stream when the warm-up was fetched. Every
// such bucket counts, so a late price or a candle saved before a restart
// that fills one does not hide the others. Buckets before the series'
// oldest candle have left the indicators' window. It is no gap if the API's
// newest candle is more than maxAPILag old at the fetch, or it has none (no
// trades since, or the market was closed). Nor are minutes up to the API's
// newest candle: the API makes no candle for a minute with no trades, so
// what it lacks before that candle was quiet, not late.
func (sr *series) gap() (from, to int64, ok bool) {
	d := int64(sr.d)
	if sr.liveFrom == 0 || sr.fetched == 0 || len(sr.closed) == 0 || sr.apiEnd+2*d < sr.fetched-int64(maxAPILag) {
		return 0, 0, false
	}
	b := max(sr.apiEnd+d, sr.closed[0].start)
	i, _ := slices.BinarySearchFunc(sr.closed, b, func(c candle, t int64) int {
		return cmp.Compare(c.start, t)
	})
	for ; b < sr.liveFrom; b += d {
		for i < len(sr.closed) && sr.closed[i].start < b {
			i++
		}
		if i < len(sr.closed) && sr.closed[i].start == b {
			continue
		}
		if !ok {
			from, ok = b, true
		}
		to = b + d
	}
	return from, to, ok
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
	need, err := indicator.Need(spec.Name, spec.Params)
	if err != nil {
		return nil, err
	}
	ind, err := replay(spec, history)
	if err != nil {
		return nil, err
	}
	return &instance{spec: spec, need: need, ind: ind}, nil
}

// replay is a new indicator for spec fed with the closes of history.
func replay(spec condition.IndicatorSpec, history []candle) (indicator.Indicator, error) {
	ind, err := indicator.New(spec.Name, spec.Params)
	if err != nil {
		return nil, err
	}
	for _, c := range history {
		ind.Add(c.close)
	}
	return ind, nil
}

// warm replaces the history with candles from the API: they are the
// reference for every bucket they cover. If they cover the open candle's
// bucket, that candle is stale (saved before a restart) and is dropped. Closed
// candles built here that are newer than the API's last one are kept.
func (sr *series) warm(api []candle) {
	if len(api) > 0 && sr.open != nil && api[len(api)-1].start >= sr.open.start {
		sr.open = nil
	}
	var hist []candle
	for _, c := range api {
		if sr.open == nil || c.start < sr.open.start {
			hist = append(hist, c)
		}
	}
	if len(hist) > 0 {
		newest := hist[len(hist)-1].start
		for _, c := range sr.closed {
			if c.start > newest {
				hist = append(hist, c)
			}
		}
	} else {
		hist = sr.closed
	}
	n := min(len(hist), sr.keep)
	sr.closed = make([]candle, n)
	copy(sr.closed, hist[len(hist)-n:])
	sr.rebuild()
	sr.rewrite, sr.added, sr.trimmed = true, nil, false
}

// rebuild replays the history into new indicators, after a change that is
// not at its end. Each spec was built before, so it cannot fail now.
func (sr *series) rebuild() {
	for _, in := range sr.inds {
		if ind, err := replay(in.spec, sr.closed); err == nil {
			in.ind = ind
		}
	}
}

// committed resets what the next commit must write. The array of a big
// batch goes with it.
func (sr *series) committed() {
	if cap(sr.added) > growStep {
		sr.added = nil
	} else {
		sr.added = sr.added[:0]
	}
	sr.trimmed, sr.rewrite = false, false
}
