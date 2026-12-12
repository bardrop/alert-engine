package condition

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/bardrop/alert-engine/app/indicator"
)

// technicalIndicatorsJSON is Twelve Data's own list of the indicators its
// API computes: each one's params and output lines. The endpoint is free and
// needs no key; refresh the copy with `go generate ./app/condition`.
//
//go:generate sh -c "curl -sf https://api.twelvedata.com/technical_indicators | python3 -m json.tool --indent 1 > technical_indicators.json"
//go:embed technical_indicators.json
var technicalIndicatorsJSON []byte

// apiIndicator is one indicator of the API list.
type apiIndicator struct {
	Params  map[string]apiParam        `json:"parameters"`
	Outputs map[string]json.RawMessage `json:"output_values"` // the output lines, by name
}

// apiParam is one param of an API indicator.
type apiParam struct {
	Type    string   `json:"type"`  // "int", "float", "bool" or "string"
	Choices []string `json:"range"` // the values a string param takes
}

// apiIndicators holds the API list by indicator name.
var apiIndicators = loadAPIIndicators(technicalIndicatorsJSON)

// checkAPI checks a 1day indicator against the API list. The API computes
// it, so the API's own rules apply, as tried on the API on 2026-12-12. An
// unknown param or a bad choice must fail here: the API ignores the param
// or swaps in its default without a word, and the rule would read a series
// the user did not write. Values come back in the API's spelling.
func checkAPI(path string, spec *IndicatorSpec) error {
	api, ok := apiIndicators[spec.Name]
	if !ok {
		return invalid(path+".name", fmt.Sprintf("unknown indicator %q", spec.Name),
			"use one of: "+strings.Join(slices.Sorted(maps.Keys(apiIndicators)), ", "))
	}
	for _, k := range slices.Sorted(maps.Keys(spec.Params)) {
		p, ok := api.Params[k]
		if !ok {
			fix := spec.Name + " takes no parameters"
			if len(api.Params) > 0 {
				fix = "use one of: " + strings.Join(slices.Sorted(maps.Keys(api.Params)), ", ")
			}
			return invalid(path+"."+k, fmt.Sprintf("%s has no parameter %q", spec.Name, k), fix)
		}
		v, err := p.value(k, spec.Params[k])
		if err != nil {
			return fmt.Errorf("%s.%s: %w", path, k, err)
		}
		spec.Params[k] = v
	}
	if spec.Output == "" {
		// The engine's own indicators name their first line. Any other reads
		// the first line of the API's answer (daily.output).
		if indicator.Supported(spec.Name) {
			spec.Output = indicator.Outputs(spec.Name)[0]
		}
		return nil
	}
	if _, ok := api.Outputs[spec.Output]; !ok {
		return invalid(path+".output", fmt.Sprintf("indicator %q has no output %q", spec.Name, spec.Output),
			"use one of: "+strings.Join(slices.Sorted(maps.Keys(api.Outputs)), ", "))
	}
	return nil
}

// value checks one param value and returns it as the API spells it.
func (p apiParam) value(key, v string) (string, error) {
	switch p.Type {
	case "int":
		// The API refuses 0, 801 and 1.5, whatever the param.
		if n, err := strconv.Atoi(v); err != nil || n < 1 || n > indicator.MaxPeriod {
			return "", fmt.Errorf("must be a whole number from 1 to %d, got %q; for example 14", indicator.MaxPeriod, v)
		}
	case "float":
		// Any number: the API takes sd=0 and sd=60, though its list says 0.001 to 50.
		if f, err := strconv.ParseFloat(v, 64); err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return "", fmt.Errorf("must be a number, got %q; for example 2", v)
		}
	case "bool":
		b, err := strconv.ParseBool(v)
		if err != nil {
			return "", fmt.Errorf("must be true or false, got %q; for example true", v)
		}
		return strconv.FormatBool(b), nil
	case "string":
		choices := p.Choices
		if strings.HasPrefix(key, "series_type") && len(choices) > 0 && !slices.Contains(choices, "volume") {
			// The API takes volume, though its list names it only for avg.
			choices = append(slices.Clone(choices), "volume")
		}
		if len(choices) == 0 {
			return v, nil
		}
		for _, c := range choices {
			if strings.EqualFold(c, v) {
				return c, nil
			}
		}
		return "", fmt.Errorf("%q is not a choice; use one of: %s", v, strings.Join(choices, ", "))
	}
	return v, nil
}

func loadAPIIndicators(raw []byte) map[string]apiIndicator {
	var list struct {
		Data map[string]apiIndicator `json:"data"`
	}
	if err := json.Unmarshal(raw, &list); err != nil || len(list.Data) == 0 {
		// The file is part of the build, and a test reads it.
		panic(fmt.Sprintf("condition: bad technical_indicators.json: %v", err))
	}
	return list.Data
}
