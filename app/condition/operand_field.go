package condition

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
)

// fieldEndpoints are the Twelve Data endpoints a field may read: reference,
// fundamentals and analysis data about one symbol.
var fieldEndpoints = []string{
	"analyst_ratings", "balance_sheet", "cash_flow", "dividends", "earnings", "earnings_estimate",
	"eps_revisions", "eps_trend", "fund_holders", "growth_estimates", "income_statement",
	"insider_transactions", "institutional_holders", "key_executives", "market_cap", "price_target",
	"profile", "quote", "recommendations", "revenue_estimate", "splits", "statistics",
}

// field is {"field": "earnings.earnings.0.surprise_prc"}: a fundamentals
// value. The first part names the API endpoint, the rest is the path in its
// response; a number is an array index.
type field string

func (f field) Value(env Env) (float64, bool) { return env.Field(string(f)) }
func (f field) Label() string                 { return string(f) }

func parseField(path string, raw json.RawMessage, u *uses) (Operand, error) {
	const example = `write "<endpoint>.<path>", for example "earnings.earnings.0.surprise_prc"`
	var p *string
	if err := json.Unmarshal(raw, &p); err != nil || p == nil {
		return nil, invalid(path, "must be a string", example)
	}
	parts := strings.Split(*p, ".")
	if len(parts) < 2 || slices.Contains(parts, "") {
		return nil, invalid(path, fmt.Sprintf("path %q needs an endpoint and a key", *p), example)
	}
	if !slices.Contains(fieldEndpoints, parts[0]) {
		return nil, invalid(path, fmt.Sprintf("endpoint %q is not a fundamentals endpoint", parts[0]),
			"use one of: "+strings.Join(fieldEndpoints, ", "))
	}
	u.field(*p)
	return field(*p), nil
}
