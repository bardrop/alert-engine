package condition

import "time"

// DailyInterval is the interval of daily rules.
const DailyInterval = "1day"

// streamIntervals are the candle sizes the engine builds from ticks.
var streamIntervals = []struct {
	name string
	d    time.Duration
}{
	{"1min", time.Minute},
	{"5min", 5 * time.Minute},
	{"15min", 15 * time.Minute},
	{"30min", 30 * time.Minute},
	{"45min", 45 * time.Minute},
	{"1h", time.Hour},
	{"2h", 2 * time.Hour},
	{"4h", 4 * time.Hour},
}

// StreamIntervals lists the intraday intervals, shortest first.
func StreamIntervals() []string {
	names := make([]string, len(streamIntervals))
	for i, iv := range streamIntervals {
		names[i] = iv.name
	}
	return names
}

// IntervalDuration returns the length of an intraday interval.
func IntervalDuration(name string) (time.Duration, bool) {
	for _, iv := range streamIntervals {
		if iv.name == name {
			return iv.d, true
		}
	}
	return 0, false
}
