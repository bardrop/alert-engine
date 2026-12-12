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
