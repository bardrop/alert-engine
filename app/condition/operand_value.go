package condition

import "encoding/json"

// constant is {"value": 1.085}.
type constant float64

func (c constant) Value(Env) (float64, bool) { return float64(c), true }
func (constant) Label() string               { return "" }

func parseValue(path string, raw json.RawMessage, _ *uses) (Operand, error) {
	var v *float64
	if err := json.Unmarshal(raw, &v); err != nil || v == nil {
		return nil, invalid(path, "must be a number", `write {"value": 1.085}`)
	}
	return constant(*v), nil
}
