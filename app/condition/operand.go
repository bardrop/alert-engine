package condition

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// Operand is one side of a comparison.
type Operand interface {
	// Value reads the operand now. false means the value is not available
	// (indicator still warming up, missing field), which makes the
	// comparison false.
	Value(env Env) (float64, bool)
	// Label names the value in an alert's "values". "" leaves it out
	// (constants add nothing to an alert).
	Label() string
}

// Env is the data a condition reads. The stream engine and the daily path
// each implement it over their own data.
type Env interface {
	Price() (float64, bool)
	Indicator(spec IndicatorSpec) (float64, bool)
	Field(path string) (float64, bool)
}

// operandParser builds an operand from its JSON payload. path points at the
// payload, for error messages. It records what data the operand reads in u.
type operandParser func(path string, raw json.RawMessage, u *uses) (Operand, error)

// operands maps the operand's JSON key to its parser. To add an operand, add
// a file with its type and parser, and one line here.
var operands = map[string]operandParser{
	"value":     parseValue,
	"price":     parsePrice,
	"indicator": parseIndicator,
	"field":     parseField,
}

func (p *parser) operand(path string, raw json.RawMessage) (Operand, error) {
	known := strings.Join(slices.Sorted(maps.Keys(operands)), ", ")
	if isNull(raw) {
		return nil, invalid(path, "missing", `add an operand such as {"price": {}} or {"value": 1}`)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil || len(obj) != 1 {
		return nil, invalid(path, fmt.Sprintf("an operand has exactly one key, got %d", len(obj)),
			"use one of: "+known+`, for example {"price": {}}`)
	}
	key := slices.Collect(maps.Keys(obj))[0]
	parse, ok := operands[key]
	if !ok {
		return nil, invalid(path, fmt.Sprintf("unknown operand %q", key), "use one of: "+known)
	}
	return parse(path+"."+key, obj[key], p.uses)
}

// uses collects what a condition reads, so the engine knows which data to
// prepare. Operand parsers record into it; the condition never switches on
// operand types.
type uses struct {
	indicators []IndicatorSpec
	fields     []string
	seen       map[string]bool
	daily      bool // reads a 1day indicator or a field
	intraday   bool // reads an intraday indicator
}

func newUses() *uses { return &uses{seen: map[string]bool{}} }

func (u *uses) indicator(s IndicatorSpec) {
	if s.Interval == DailyInterval {
		u.daily = true
	} else {
		u.intraday = true
	}
	if key := "indicator:" + s.Key(); !u.seen[key] {
		u.seen[key] = true
		u.indicators = append(u.indicators, s)
	}
}

func (u *uses) field(path string) {
	u.daily = true
	if key := "field:" + path; !u.seen[key] {
		u.seen[key] = true
		u.fields = append(u.fields, path)
	}
}

func (u *uses) kind() (Kind, error) {
	switch {
	case u.daily && u.intraday:
		return "", invalid("condition", "mixes daily data (1day indicators, fields) with intraday indicators",
			"split it into a daily rule and a stream rule")
	case u.daily:
		return Daily, nil
	default:
		return Stream, nil
	}
}
