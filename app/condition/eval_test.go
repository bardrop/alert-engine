package condition

import (
	"math"
	"testing"
)

// env is a test Env with settable data.
type env struct {
	price      float64
	noPrice    bool
	indicators map[string]float64 // by IndicatorSpec.Key()
	fields     map[string]float64
}

func (e *env) Price() (float64, bool) { return e.price, !e.noPrice }

func (e *env) Indicator(s IndicatorSpec) (float64, bool) {
	v, ok := e.indicators[s.Key()]
	return v, ok
}

func (e *env) Field(path string) (float64, bool) {
	v, ok := e.fields[path]
	return v, ok
}

func mustParse(t *testing.T, raw string) *Condition {
	t.Helper()
	c, err := Parse([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// prices steps c once per price and returns which steps fired.
func prices(c *Condition, st *State, ps ...float64) []bool {
	var fired []bool
	for _, p := range ps {
		f, _ := c.Step(&env{price: p}, st)
		fired = append(fired, f)
	}
	return fired
}

func equal(a, b []bool) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestStepFiresOnRiseOnly(t *testing.T) {
	c := mustParse(t, `{"left":{"price":{}},"op":"gt","right":{"value":0}}`)
	var st State
	if got := prices(c, &st, 1, 2); !equal(got, []bool{true, false}) {
		t.Fatalf("fired = %v, want [true false]", got)
	}
	if st.FireSeq != 1 {
		t.Fatalf("fire_seq = %d, want 1", st.FireSeq)
	}
}

func TestCrossNoPrevious(t *testing.T) {
	c := mustParse(t, `{"left":{"price":{}},"op":"crosses_above","right":{"value":0}}`)
	var st State
	if got := prices(c, &st, 1); got[0] {
		t.Fatal("the first tick must never cross")
	}
}

func TestCrossAbove(t *testing.T) {
	c := mustParse(t, `{"left":{"price":{}},"op":"crosses_above","right":{"value":1.085}}`)
	var st State
	if got := prices(c, &st, 1.0849, 1.0852, 1.0853); !equal(got, []bool{false, true, false}) {
		t.Fatalf("fired = %v, want [false true false]", got)
	}
}

func TestCrossBelowFromEqual(t *testing.T) {
	c := mustParse(t, `{"left":{"price":{}},"op":"crosses_below","right":{"value":10}}`)
	var st State
	// prev left >= right (10 >= 10), now left < right: a crossing.
	if got := prices(c, &st, 10, 9); !equal(got, []bool{false, true}) {
		t.Fatalf("fired = %v, want [false true]", got)
	}
}

func TestRearm(t *testing.T) {
	c := mustParse(t, `{"left":{"price":{}},"op":"gt","right":{"value":0}}`)
	var st State
	if got := prices(c, &st, 1, -1, 1); !equal(got, []bool{true, false, true}) {
		t.Fatalf("fired = %v, want [true false true]", got)
	}
	if st.FireSeq != 2 {
		t.Fatalf("fire_seq = %d, want 2", st.FireSeq)
	}
}

// A short-circuit all/any would skip comparison #1 while #0 is false, so its
// previous values would go stale and a later cross would be judged wrongly.
func TestAllDoesNotShortCircuit(t *testing.T) {
	c := mustParse(t, `{"all":[
		{"left":{"price":{}},"op":"gt","right":{"value":100}},
		{"left":{"price":{}},"op":"crosses_above","right":{"value":1.0}}]}`)
	var st State
	prices(c, &st, 0.9)
	if want := (Prev{L: 0.9, R: 1.0, OK: true}); st.Prev[1] != want {
		t.Fatalf("after tick 1: prev[1] = %+v, want %+v", st.Prev[1], want)
	}
	prices(c, &st, 1.1)
	if want := (Prev{L: 1.1, R: 1.0, OK: true}); st.Prev[1] != want {
		t.Fatalf("after tick 2: prev[1] = %+v, want %+v", st.Prev[1], want)
	}
}

func TestMissingValueClearsPrev(t *testing.T) {
	c := mustParse(t, `{"left":{"field":"statistics.x.y"},"op":"crosses_above","right":{"value":1}}`)
	var st State
	e := &env{fields: map[string]float64{"statistics.x.y": 0}}
	c.Step(e, &st)
	if !st.Prev[0].OK {
		t.Fatal("prev should be set after a present value")
	}
	delete(e.fields, "statistics.x.y")
	if fired, _ := c.Step(e, &st); fired || st.Prev[0].OK {
		t.Fatalf("missing value: fired=%v prev=%+v, want false and cleared", fired, st.Prev[0])
	}
	// Back with a high value, but no previous values: no cross.
	e.fields["statistics.x.y"] = 2
	if fired, _ := c.Step(e, &st); fired {
		t.Fatal("a cross needs previous values; they were cleared")
	}
}

func TestNonFiniteCountsAsMissing(t *testing.T) {
	c := mustParse(t, `{"left":{"price":{}},"op":"lt","right":{"value":1}}`)
	var st State
	if fired, _ := c.Step(&env{price: math.NaN()}, &st); fired || st.Prev[0].OK {
		t.Fatalf("NaN: fired=%v prev=%+v, want false and cleared", fired, st.Prev[0])
	}
	if fired, _ := c.Step(&env{noPrice: true}, &st); fired {
		t.Fatal("no price: must not fire")
	}
}

func TestAnyOneTrue(t *testing.T) {
	c := mustParse(t, `{"any":[
		{"left":{"price":{}},"op":"lt","right":{"value":0}},
		{"left":{"price":{}},"op":"gt","right":{"value":0}}]}`)
	var st State
	if got := prices(c, &st, 3000, 3001); !equal(got, []bool{true, false}) {
		t.Fatalf("fired = %v, want [true false]", got)
	}
}

func TestStepValues(t *testing.T) {
	c := mustParse(t, `{"all":[
		{"left":{"price":{}},"op":"gt","right":{"value":1}},
		{"left":{"indicator":{"name":"rsi","interval":"5min","time_period":14}},"op":"lt","right":{"value":40}}]}`)
	var st State
	e := &env{price: 2, indicators: map[string]float64{c.Indicators[0].Key(): 30}}
	fired, values := c.Step(e, &st)
	if !fired {
		t.Fatal("want a firing")
	}
	if values["price"] != 2 || values["rsi(5min,time_period=14)"] != 30 || len(values) != 2 {
		t.Fatalf("values = %v", values)
	}
}

// Rebase moves the cross baseline and fires nothing. It leaves Last alone,
// so a level that is true now still fires on the next Step: a warm-up must
// never swallow an alert.
func TestRebaseFiresNothingAndKeepsLevels(t *testing.T) {
	c := mustParse(t, `{"all":[{"left":{"price":{}},"op":"crosses_above","right":{"value":5}},`+
		`{"left":{"price":{}},"op":"gt","right":{"value":5}}]}`)
	var st State
	prices(c, &st, 1) // below: the cross baseline is 1
	c.Rebase(&env{price: 9}, &st)
	if st.Last || st.FireSeq != 0 {
		t.Fatalf("state after Rebase = %+v, want nothing fired", st)
	}
	if got := prices(c, &st, 9); !equal(got, []bool{false}) {
		t.Fatalf("fired = %v, want [false]: the cross is judged from 9", got)
	}

	level := mustParse(t, `{"left":{"price":{}},"op":"gt","right":{"value":5}}`)
	var lst State
	level.Rebase(&env{price: 9}, &lst)
	if got := prices(level, &lst, 9); !equal(got, []bool{true}) {
		t.Fatalf("fired = %v, want [true]: a true level fires on the next Step", got)
	}
}

// Recheck judges levels on the new values but holds every cross false.
func TestRecheckHoldsCrosses(t *testing.T) {
	cross := mustParse(t, `{"left":{"price":{}},"op":"crosses_above","right":{"value":5}}`)
	var st State
	prices(cross, &st, 1)
	if fired, _ := cross.Recheck(&env{price: 9}, &st); fired {
		t.Fatal("a cross fired on a Recheck")
	}
	level := mustParse(t, `{"left":{"price":{}},"op":"gt","right":{"value":5}}`)
	var lst State
	prices(level, &lst, 1)
	if fired, _ := level.Recheck(&env{price: 9}, &lst); !fired {
		t.Fatal("a level that became true did not fire on a Recheck")
	}
}
