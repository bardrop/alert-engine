package condition

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// Operator compares the two sides. pl and pr are the previous left and right
// values; they are valid only for Cross operators.
type Operator struct {
	// Cross operators need the previous values. With none (first tick, or
	// after a missing value) they are false.
	Cross bool
	Test  func(pl, pr, l, r float64) bool
}

// operators maps the "op" name to its test. To add an operator, add a line.
var operators = map[string]Operator{
	"gt":  {Test: func(_, _, l, r float64) bool { return l > r }},
	"gte": {Test: func(_, _, l, r float64) bool { return l >= r }},
	"lt":  {Test: func(_, _, l, r float64) bool { return l < r }},
	"lte": {Test: func(_, _, l, r float64) bool { return l <= r }},
	"crosses_above": {Cross: true, Test: func(pl, pr, l, r float64) bool {
		return pl <= pr && l > r
	}},
	"crosses_below": {Cross: true, Test: func(pl, pr, l, r float64) bool {
		return pl >= pr && l < r
	}},
}

func parseOperator(path string, raw json.RawMessage) (string, Operator, error) {
	known := "use one of: " + strings.Join(slices.Sorted(maps.Keys(operators)), ", ")
	if isNull(raw) {
		return "", Operator{}, invalid(path, "missing", known)
	}
	var name string
	if err := json.Unmarshal(raw, &name); err != nil {
		return "", Operator{}, invalid(path, "must be a string", known)
	}
	op, ok := operators[name]
	if !ok {
		return "", Operator{}, invalid(path, fmt.Sprintf("unknown operator %q", name), known)
	}
	return name, op, nil
}
