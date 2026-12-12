package web

import (
	"strings"
	"testing"
)

func TestUniqueKeys(t *testing.T) {
	tests := []struct {
		name, body string
		want       string // the error; "" for none
	}{
		{"nested in a list",
			`{"name":"a","condition":{"all":[{"left":{"price":{}},"op":"gt","right":{"value":1}},{"left":{"price":{}},"op":"gt","op":"lt","right":{"value":2}}]}}`,
			`condition.all[1]: key "op" is listed twice; send each key once`},
		{"top level", `{"name":"a","symbols":["X"],"name":"b"}`, `body: key "name" is listed twice; send each key once`},
		{"in a tick", `{"ticks":[{"symbol":"EVAL:A","price":1},{"symbol":"EVAL:A","price":1,"price":2}]}`,
			`ticks[1]: key "price" is listed twice; send each key once`},
		{"deep after a list", `{"a":[1,{"b":{"c":1,"c":2}}]}`, `a[1].b: key "c" is listed twice; send each key once`},
		{"a list at the top", `[{"a":1},{"a":1,"a":2}]`, `body[1]: key "a" is listed twice; send each key once`},
		// encoding/json fills a struct field from any case of its name, last one winning.
		{"only the case differs", `{"name":"a","Name":"b"}`, `body: key "Name" is listed twice (also as "name"); send each key once`},
		{"same key in sibling objects", `{"a":{"x":1},"b":{"x":2},"c":[{"x":1},{"x":2}]}`, ""},
		{"same key at another depth", `{"x":{"x":{"x":1}}}`, ""},
		{"a key that looks like a path", `{"a.b":1,"a":{"b":2}}`, ""},
		{"empty", ``, ""},
		{"scalars", `[1,"a",true,null,1e999]`, ""},
		// The caller's decode explains bad JSON better: no claim about keys.
		{"invalid after a repeat", `{"a":1,"a":2,`, ""},
		{"trailing data", `{"a":1} {"a":2}`, ""},
		{"too deep to be valid", strings.Repeat("[", 10001) + strings.Repeat("]", 10001), ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := UniqueKeys([]byte(tt.body))
			got := ""
			if err != nil {
				got = err.Error()
			}
			if got != tt.want {
				t.Errorf("UniqueKeys = %q, want %q", got, tt.want)
			}
		})
	}
}

// A repeat deep inside a large body is still found, without a stack
// overflow.
func TestUniqueKeysDeepAndLarge(t *testing.T) {
	deep := strings.Repeat(`{"a":`, 5000) + `{"k":1,"k":2}` + strings.Repeat("}", 5000)
	err := UniqueKeys([]byte(deep))
	if err == nil || !strings.HasSuffix(err.Error(), `.a: key "k" is listed twice; send each key once`) {
		t.Fatalf("deep repeat: %v", err)
	}
	var b strings.Builder
	b.WriteString(`{"ticks":[`)
	for range 20000 {
		b.WriteString(`{"symbol":"EVAL:A","price":1.0849,"timestamp":"2026-12-12T15:00:00.120Z"},`)
	}
	b.WriteString(`{"symbol":"EVAL:A","symbol":"EVAL:B"}]}`)
	if err := UniqueKeys([]byte(b.String())); err == nil || err.Error() != `ticks[20000]: key "symbol" is listed twice; send each key once` {
		t.Fatalf("large body: %v", err)
	}
}
