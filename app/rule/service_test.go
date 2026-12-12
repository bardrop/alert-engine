package rule

import (
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/bardrop/alert-engine/app/symbol"
)

type recorder struct{ added, removed []string }

func (r *recorder) RuleAdded(x Rule)   { r.added = append(r.added, x.ID) }
func (r *recorder) RuleRemoved(x Rule) { r.removed = append(r.removed, x.ID) }

func TestServiceNotifiesListeners(t *testing.T) {
	rec := &recorder{}
	_, svc := newTestAPI(t, rec)
	ctx := context.Background()

	r, err := svc.Create(ctx, "u1", []byte(`{"name":"x","symbols":["BTC/USD"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":0}}}`))
	if err != nil {
		t.Fatal(err)
	}
	if r.Parsed == nil || r.Kind != "stream" {
		t.Fatalf("created rule not parsed: %+v", r)
	}
	if err := svc.Delete(ctx, "u1", r.ID); err != nil {
		t.Fatal(err)
	}
	if len(rec.added) != 1 || rec.added[0] != r.ID || len(rec.removed) != 1 || rec.removed[0] != r.ID {
		t.Fatalf("listener saw added=%v removed=%v", rec.added, rec.removed)
	}
}

func TestServiceAllParsesStoredRules(t *testing.T) {
	_, svc := newTestAPI(t)
	ctx := context.Background()
	for _, u := range []string{"u1", "u2"} {
		if _, err := svc.Create(ctx, u, []byte(`{"name":"x","symbols":["AAPL"],"condition":{"left":{"field":"statistics.a.b"},"op":"gt","right":{"value":0}}}`)); err != nil {
			t.Fatal(err)
		}
	}
	all, err := svc.All(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 2 || all[0].Parsed == nil || all[0].Kind != "daily" {
		t.Fatalf("all = %+v", all)
	}
}

func TestServiceErrors(t *testing.T) {
	_, svc := newTestAPI(t)
	ctx := context.Background()
	_, err := svc.Create(ctx, "u1", []byte(`{"name":"x","symbols":[],"condition":{}}`))
	var verr *ValidationError
	if !errors.As(err, &verr) {
		t.Fatalf("create error = %v, want *ValidationError", err)
	}
	if err := svc.Delete(ctx, "u1", "r_missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("delete error = %v, want ErrNotFound", err)
	}
}

func TestCreateBodyErrors(t *testing.T) {
	const cond = `"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}`
	const example = `send {"name": "...", "symbols": ["EUR/USD"], "condition": {...}}`
	tests := []struct {
		name, body, want string
	}{
		{"unknown field", `{"name":"x","symbols":["AAPL"],` + cond + `,"cooldown":60}`,
			`unknown field "cooldown"; send only name, symbols and condition`},
		{"symbol instead of symbols", `{"name":"x","symbol":"AAPL",` + cond + `}`,
			`unknown field "symbol"; send only name, symbols and condition`},
		{"a key in another case", `{"Name":"x","symbols":["AAPL"],` + cond + `}`,
			`unknown field "Name"; keys are lowercase: send "name"`},
		{"another key in another case", `{"name":"x","SYMBOLS":["AAPL"],` + cond + `}`,
			`unknown field "SYMBOLS"; keys are lowercase: send "symbols"`},
		{"a second object", `{"name":"x","symbols":["AAPL"],` + cond + `} {"name":"y"}`,
			`body has data after the JSON object; ` + example},
		{"junk after the object", `{"name":"x","symbols":["AAPL"],` + cond + `} x`,
			`body has data after the JSON object; ` + example},
		{"empty", ``, `body is empty; ` + example},
		{"cut short", `{"name": `, `body is not valid JSON (unexpected EOF); ` + example},
	}
	_, svc := newTestAPI(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := svc.Create(context.Background(), "u1", []byte(tt.body))
			var verr *ValidationError
			if !errors.As(err, &verr) || verr.Reason != tt.want {
				t.Fatalf("error = %v\nwant %s", err, tt.want)
			}
		})
	}
	// Space after the object is fine.
	if _, err := svc.Create(context.Background(), "u1", []byte(`{"name":"x","symbols":["AAPL"],`+cond+"}\n \t")); err != nil {
		t.Fatalf("trailing space: %v", err)
	}
}

const price = `"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}`

func TestCreateRefusesSymbolsTwelveDataDoesNotKnow(t *testing.T) {
	rec := &recorder{}
	_, svc := newTestAPI(t, rec)
	svc.CheckSymbols(symbol.NewList([]string{"AAPL", "ETH/USD", "DOGE/USD", "AUD/USD"}), "EVAL:")
	tests := []struct {
		symbols, want string
	}{
		{`["eth/usd"]`, `symbols[0]: "eth/usd" is not a symbol; use "ETH/USD"`},
		{`["AAPL","DOGE/USD:Binance"]`, `symbols[1]: "DOGE/USD:Binance" has an exchange suffix, which is not supported; use the plain symbol "DOGE/USD"`},
		// Exchange names can have spaces; the hint must still say what to use.
		{`["DOGE/USD:Coinbase Pro"]`, `symbols[0]: "DOGE/USD:Coinbase Pro" has an exchange suffix, which is not supported; use the plain symbol "DOGE/USD"`},
		{`["DOGE USD:Binance"]`, `symbols[0]: "DOGE USD:Binance" is not a symbol; use a ticker such as "AAPL" or "EUR/USD"`},
		{`["EVAL:A B"]`, `symbols[0]: "EVAL:A B" is not a symbol; use a ticker such as "AAPL" or "EUR/USD"`},
		{`["AUDUSD"]`, `symbols[0]: "AUDUSD" is an unknown symbol; check the spelling (forex and crypto use a slash, e.g. "AUD/USD")`},
	}
	for _, tt := range tests {
		_, err := svc.Create(context.Background(), "u1", []byte(`{"name":"x","symbols":`+tt.symbols+`,`+price+`}`))
		var verr *ValidationError
		if !errors.As(err, &verr) || verr.Reason != tt.want {
			t.Errorf("symbols %s: error = %v\nwant %s", tt.symbols, err, tt.want)
		}
	}
	if len(rec.added) != 0 {
		t.Errorf("listeners told about refused rules: %v", rec.added)
	}
	// EVAL: symbols are fed by POST /eval/ticks, not Twelve Data.
	if _, err := svc.Create(context.Background(), "u1", []byte(`{"name":"x","symbols":["ETH/USD","EVAL:A"],`+price+`}`)); err != nil {
		t.Fatalf("known symbols: %v", err)
	}
}

// Never fail open: before the list loads, a rule on a market symbol gets
// 503, not 201.
func TestCreateWaitsForTheSymbolList(t *testing.T) {
	_, svc := newTestAPI(t)
	noList := symbol.NewCatalog(filepath.Join(t.TempDir(), "symbols.txt"), nil, slog.New(slog.DiscardHandler))
	svc.CheckSymbols(noList, "EVAL:")

	_, err := svc.Create(context.Background(), "u1", []byte(`{"name":"x","symbols":["EVAL:A","AAPL"],`+price+`}`))
	var uerr *UnavailableError
	if !errors.As(err, &uerr) || uerr.RetryAfter != 30*time.Second ||
		uerr.Reason != `symbols[1]: "AAPL" can't be checked yet, as the list of Twelve Data symbols is still loading; retry in 30 seconds` {
		t.Fatalf("error = %#v, want *UnavailableError", err)
	}
	// A request with a lasting problem gets its 400 first.
	_, err = svc.Create(context.Background(), "u1", []byte(`{"name":"x","symbols":["AAPL"],"condition":{}}`))
	if verr := (*ValidationError)(nil); !errors.As(err, &verr) {
		t.Fatalf("bad condition: error = %v, want *ValidationError", err)
	}
	// EVAL: symbols need no list.
	if _, err := svc.Create(context.Background(), "u1", []byte(`{"name":"x","symbols":["EVAL:A"],`+price+`}`)); err != nil {
		t.Fatalf("EVAL: only: %v", err)
	}
}
