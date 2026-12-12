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
	if len(st.Prev) != len(c.Comparisons) {
		st.Prev = make([]Prev, len(c.Comparisons))
	}
	now := c.Root.eval(env, st.Prev)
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
// judged against stale ones.
func (n *Node) eval(env Env, prev []Prev) bool {
	switch {
	case n.Cmp != nil:
		return n.Cmp.eval(env, &prev[n.Cmp.Index])
	case n.All != nil:
		ok := true
		for _, child := range n.All {
			ok = child.eval(env, prev) && ok
		}
		return ok
	default:
		ok := false
		for _, child := range n.Any {
			ok = child.eval(env, prev) || ok
		}
		return ok
	}
}

func (c *Comparison) eval(env Env, prev *Prev) bool {
	l, okL := read(c.Left, env)
	r, okR := read(c.Right, env)
	if !okL || !okR {
		*prev = Prev{} // a cross needs two present readings in a row
		return false
	}
	result := (!c.Op.Cross || prev.OK) && c.Op.Test(prev.L, prev.R, l, r)
	*prev = Prev{L: l, R: r, OK: true}
	return result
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
