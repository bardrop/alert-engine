package condition

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
)

// IndicatorSpec names one indicator series.
type IndicatorSpec struct {
	Name     string
	Interval string
	Output   string            // which value of a multi-output indicator; "" = the first
	Params   map[string]string // canonical text: numbers as strconv 'f' -1, e.g. "14"
}

// Key is the same for specs that mean the same series, whatever the JSON
// key order or number spelling. Equal keys share one indicator instance.
func (s IndicatorSpec) Key() string {
	var b strings.Builder
	b.WriteString(s.Name + "|" + s.Interval + "|" + s.Output)
	for _, k := range slices.Sorted(maps.Keys(s.Params)) {
		b.WriteString("|" + k + "=" + s.Params[k])
	}
	return b.String()
}

// label reads like rsi(5min,time_period=14) or macd(1h).macd_signal.
func (s IndicatorSpec) label() string {
	var b strings.Builder
	b.WriteString(s.Name + "(" + s.Interval)
	for _, k := range slices.Sorted(maps.Keys(s.Params)) {
		b.WriteString("," + k + "=" + s.Params[k])
	}
	b.WriteString(")")
	if s.Output != "" && s.Output != s.Name {
		b.WriteString("." + s.Output)
	}
	return b.String()
}

// streamOutputs lists the indicators the engine computes itself on intraday
// candles, with their outputs (the first is the default, as in the API).
var streamOutputs = map[string][]string{
	"sma":    {"sma"},
	"ema":    {"ema"},
	"rsi":    {"rsi"},
	"roc":    {"roc"},
	"macd":   {"macd", "macd_signal", "macd_hist"},
	"bbands": {"upper_band", "middle_band", "lower_band"},
}

// indicator is {"indicator": {"name": "rsi", "interval": "5min", "time_period": 14}}.
type indicator struct {
	spec  IndicatorSpec
	label string
}

func (o indicator) Value(env Env) (float64, bool) { return env.Indicator(o.spec) }
func (o indicator) Label() string                 { return o.label }

func parseIndicator(path string, raw json.RawMessage, u *uses) (Operand, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return nil, invalid(path, "must be an object", `write {"indicator": {"name": "rsi", "interval": "5min", "time_period": 14}}`)
	}
	spec := IndicatorSpec{Params: map[string]string{}}
	for _, k := range slices.Sorted(maps.Keys(obj)) {
		v, ok := scalar(obj[k])
		if !ok {
			return nil, invalid(path+"."+k, "must be a string or a number", `for example "time_period": 14`)
		}
		switch k {
		case "name":
			spec.Name = strings.ToLower(v)
		case "interval":
			spec.Interval = v
		case "output":
			spec.Output = strings.ToLower(v)
		default:
			spec.Params[k] = v
		}
	}
	if spec.Name == "" {
		return nil, invalid(path+".name", "missing", `name an indicator, for example "rsi"`)
	}
	intervals := "use one of: " + strings.Join(StreamIntervals(), ", ") + ", " + DailyInterval
	if spec.Interval == "" {
		return nil, invalid(path+".interval", "missing", intervals)
	}
	if spec.Interval != DailyInterval {
		if _, ok := IntervalDuration(spec.Interval); !ok {
			return nil, invalid(path+".interval", fmt.Sprintf("interval %q is not supported", spec.Interval), intervals)
		}
		if _, ok := streamOutputs[spec.Name]; !ok {
			return nil, invalid(path+".name", fmt.Sprintf("indicator %q is not supported on intraday intervals", spec.Name),
				"use one of: "+strings.Join(slices.Sorted(maps.Keys(streamOutputs)), ", ")+`, or interval "1day" for any API indicator`)
		}
	}
	if err := checkOutput(path, &spec); err != nil {
		return nil, err
	}
	u.indicator(spec)
	return indicator{spec: spec, label: spec.label()}, nil
}

// checkOutput fills in and checks the output of an indicator we know, so
// equal series get equal keys and the daily path knows which API value to
// read. Other API indicators (1day only) keep what the rule says.
func checkOutput(path string, spec *IndicatorSpec) error {
	outputs, ok := streamOutputs[spec.Name]
	if !ok {
		return nil
	}
	if spec.Output == "" {
		spec.Output = outputs[0]
	}
	if !slices.Contains(outputs, spec.Output) {
		return invalid(path+".output", fmt.Sprintf("indicator %q has no output %q", spec.Name, spec.Output),
			"use one of: "+strings.Join(outputs, ", "))
	}
	return nil
}

// scalar returns a JSON string or number as canonical text.
func scalar(raw json.RawMessage) (string, bool) {
	raw = bytes.TrimSpace(raw)
	if len(raw) > 0 && raw[0] == '"' {
		var s string
		if json.Unmarshal(raw, &s) != nil {
			return "", false
		}
		// "2" and 2 are the same parameter.
		if f, err := strconv.ParseFloat(s, 64); err == nil {
			return strconv.FormatFloat(f, 'f', -1, 64), true
		}
		return s, true
	}
	var f float64
	if json.Unmarshal(raw, &f) != nil {
		return "", false
	}
	return strconv.FormatFloat(f, 'f', -1, 64), true
}
