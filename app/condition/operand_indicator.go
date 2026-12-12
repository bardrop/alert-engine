package condition

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/bardrop/alert-engine/app/indicator"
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

// reservedParams are Twelve Data query params that would change the request
// itself rather than the indicator.
var reservedParams = []string{"apikey", "symbol", "interval", "outputsize", "format", "order", "timezone",
	"start_date", "end_date", "date", "dp", "delimiter", "prepost", "exchange", "mic_code", "country", "type"}

var paramName = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

// indicatorOperand is {"indicator": {"name": "rsi", "interval": "5min", "time_period": 14}}.
type indicatorOperand struct {
	spec  IndicatorSpec
	label string
}

func (o indicatorOperand) Value(env Env) (float64, bool) { return env.Indicator(o.spec) }
func (o indicatorOperand) Label() string                 { return o.label }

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
			if !paramName.MatchString(k) || slices.Contains(reservedParams, k) {
				return nil, invalid(path+"."+k, "reserved or malformed parameter",
					"use the indicator's own parameters, such as time_period")
			}
			spec.Params[k] = v
		}
	}
	if spec.Name == "" || !paramName.MatchString(spec.Name) {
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
		if !indicator.Supported(spec.Name) {
			return nil, invalid(path+".name", fmt.Sprintf("indicator %q is not supported on intraday intervals", spec.Name),
				"use one of: "+strings.Join(indicator.Names(), ", ")+`, or interval "1day" for any API indicator`)
		}
	}
	if indicator.Supported(spec.Name) {
		if err := checkKnown(path, &spec); err != nil {
			return nil, err
		}
	}
	u.indicator(spec)
	return indicatorOperand{spec: spec, label: spec.label()}, nil
}

// checkKnown validates an indicator the engine can compute: the same params
// and ranges the API takes, checked now so a bad rule fails at creation. It
// fills in the default output, so equal series get equal keys and the daily
// path knows which API value to read.
func checkKnown(path string, spec *IndicatorSpec) error {
	params := maps.Clone(spec.Params)
	if spec.Interval == DailyInterval {
		delete(params, "series_type") // the API computes 1day; any series works there
	}
	if _, err := indicator.New(spec.Name, params); err != nil {
		return invalid(path, err.Error(), "see the indicator parameters in GET /openapi.json")
	}
	outputs := indicator.Outputs(spec.Name)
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
