package condition

import "encoding/json"

// price is {"price": {}}: the latest tick on the stream, the close of the
// latest closed daily candle in a daily rule.
type price struct{}

func (price) Value(env Env) (float64, bool) { return env.Price() }
func (price) Label() string                 { return "price" }

func parsePrice(path string, raw json.RawMessage, _ *uses) (Operand, error) {
	var params map[string]json.RawMessage
	if err := json.Unmarshal(raw, &params); err != nil || len(params) > 0 {
		return nil, invalid(path, "takes no parameters", `write {"price": {}}`)
	}
	return price{}, nil
}
