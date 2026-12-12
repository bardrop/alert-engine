package condition

import "math"

// Prev holds a comparison's values from the previous evaluation.
type Prev struct {
	L  float64 `json:"l"`
	R  float64 `json:"r"`
	OK bool    `json:"ok"`
}

// State is what one (rule, symbol) pair remembers between evaluations. The
// caller stores it in the same transaction as the alerts it produced.
type State struct {
	Last     bool   `json:"last"`                // condition result last time
	FireSeq  int64  `json:"fire_seq"`            // number of firings so far
	Prev     []Prev `json:"prev"`                // per comparison, by Index
	LastDate string `json:"last_date,omitempty"` // daily rules: last evaluated candle
}

// Step evaluates the condition once and updates st. It fires when the
// condition becomes true: true now and false last time. values names every
// available operand value; it is built only on a firing.
func (c *Condition) Step(env Env, st *State) (fired bool, values map[string]float64) {
	return c.step(env, st, true)
}

// Recheck is Step after the history under the rule changed with no candle
// closing, as when a late price corrects a closed candle. Levels are judged
// on the new values. A cross is held false, since it is true only on the
// tick that closes a candle, and is judged from the new values on.
func (c *Condition) Recheck(env Env, st *State) (fired bool, values map[string]float64) {
	return c.step(env, st, false)
}

// Rebase sets each comparison's previous values to the current ones without
// evaluating the rule. Call it when the history under the rule was replaced,
// as a warm-up does: the values moved, but nothing crossed, so the next Step
// judges a cross from these values. It never fires, and it leaves Last alone,
// so a level that is true now still fires on the next Step.
func (c *Condition) Rebase(env Env, st *State) {
	if len(st.Prev) != len(c.Comparisons) {
		st.Prev = make([]Prev, len(c.Comparisons))
	}
	for _, cmp := range c.Comparisons {
		st.Prev[cmp.Index] = cmp.reading(env)
	}
}

func (c *Condition) step(env Env, st *State, crosses bool) (fired bool, values map[string]float64) {
	if len(st.Prev) != len(c.Comparisons) {
		st.Prev = make([]Prev, len(c.Comparisons))
	}
	now := c.Root.eval(env, st.Prev, crosses)
	fired = now && !st.Last
	st.Last = now
	if !fired {
		return false, nil
	}
	st.FireSeq++
	return true, c.values(env)
}

// eval evaluates every child of all/any, with no short circuit: a skipped
// comparison would not update its previous values, and a later cross would be
// judged against stale ones. With crosses false, every cross is false.
func (n *Node) eval(env Env, prev []Prev, crosses bool) bool {
	switch {
	case n.Cmp != nil:
		return n.Cmp.eval(env, &prev[n.Cmp.Index], crosses)
	case n.All != nil:
		ok := true
		for _, child := range n.All {
			ok = child.eval(env, prev, crosses) && ok
		}
		return ok
	default:
		ok := false
		for _, child := range n.Any {
			ok = child.eval(env, prev, crosses) || ok
		}
		return ok
	}
}

func (c *Comparison) eval(env Env, prev *Prev, crosses bool) bool {
	now := c.reading(env)
	// A cross needs two present readings in a row, and is held false on a
	// Recheck.
	result := now.OK && (!c.Op.Cross || (crosses && prev.OK)) && c.Op.Test(prev.L, prev.R, now.L, now.R)
	*prev = now
	return result
}

// reading reads both sides now. OK is false if either is missing.
func (c *Comparison) reading(env Env) Prev {
	l, okL := read(c.Left, env)
	r, okR := read(c.Right, env)
	if !okL || !okR {
		return Prev{}
	}
	return Prev{L: l, R: r, OK: true}
}

// read treats NaN and Inf as missing: they compare false and cannot be
// stored as JSON.
func read(o Operand, env Env) (float64, bool) {
	v, ok := o.Value(env)
	return v, ok && !math.IsNaN(v) && !math.IsInf(v, 0)
}

func (c *Condition) values(env Env) map[string]float64 {
	values := make(map[string]float64)
	for _, cmp := range c.Comparisons {
		for _, o := range [2]Operand{cmp.Left, cmp.Right} {
			if label := o.Label(); label != "" {
				if v, ok := read(o, env); ok {
					values[label] = v
				}
			}
		}
	}
	return values
}
