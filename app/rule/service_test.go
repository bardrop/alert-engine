package rule

import (
	"context"
	"errors"
	"testing"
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
