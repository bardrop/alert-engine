package condition

import (
	"strings"
	"testing"
)

func TestParseErrors(t *testing.T) {
	const cmp = `{"left":{"price":{}},"op":"gt","right":{"value":1}}`
	tests := []struct {
		name string
		raw  string
		want string // the error must contain this
	}{
		{"V01 unsupported interval",
			`{"left":{"indicator":{"name":"rsi","interval":"13min","time_period":14}},"op":"lt","right":{"value":30}}`,
			`condition.left.indicator.interval: interval "13min" is not supported`},
		{"news inside all",
			`{"all":[{"news":{}},` + cmp + `]}`,
			`condition.all[0].news: news must be the whole condition`},
		{"news with options",
			`{"news":{"lang":"en"}}`,
			`condition.news: unknown key "lang"; send {"news": {}}`},
		{"news not an object",
			`{"news":null}`,
			`condition.news: must be an object; send {"news": {}}`},
		{"news with a comparison",
			`{"news":{},"left":{"price":{}}}`,
			`condition: unknown key "left"`},
		{"V02 unknown operator",
			`{"left":{"price":{}},"op":"between","right":{"value":1}}`,
			`condition.op: unknown operator "between"`},
		{"V03 unknown operand",
			`{"left":{"vibes":{}},"op":"gt","right":{"value":1}}`,
			`condition.left: unknown operand "vibes"`},
		{"V04 missing right",
			`{"left":{"price":{}},"op":"gt"}`,
			`condition.right: missing`},
		{"missing op", `{"left":{"price":{}},"right":{"value":1}}`, `condition.op: missing`},
		{"null condition", `null`, `condition: missing`},
		{"not an object", `[1]`, `condition: must be an object`},
		{"empty all", `{"all":[]}`, `condition.all: empty`},
		{"any is not a list", `{"any":{}}`, `condition.any: must be a list`},
		{"all mixed with a comparison", `{"all":[` + cmp + `],"op":"gt"}`, `condition: unknown key "op"`},
		{"unknown node key", `{"left":{"price":{}},"op":"gt","right":{"value":1},"extra":1}`, `condition: unknown key "extra"`},
		{"two keys in one operand",
			`{"left":{"price":{},"value":1},"op":"gt","right":{"value":1}}`,
			`condition.left: an operand has exactly one key`},
		{"empty operand", `{"left":{},"op":"gt","right":{"value":1}}`, `condition.left: an operand has exactly one key`},
		{"path through nesting",
			`{"all":[` + cmp + `,{"any":[{"left":{"vibes":1},"op":"gt","right":{"value":1}}]}]}`,
			`condition.all[1].any[0].left: unknown operand "vibes"`},
		{"value not a number", `{"left":{"value":"x"},"op":"gt","right":{"value":1}}`, `condition.left.value: must be a number`},
		{"value null", `{"left":{"value":null},"op":"gt","right":{"value":1}}`, `condition.left.value: must be a number`},
		{"price with params", `{"left":{"price":{"x":1}},"op":"gt","right":{"value":1}}`, `condition.left.price: takes no parameters`},
		{"indicator without interval",
			`{"left":{"indicator":{"name":"rsi"}},"op":"gt","right":{"value":1}}`,
			`condition.left.indicator.interval: missing`},
		{"indicator without name",
			`{"left":{"indicator":{"interval":"5min"}},"op":"gt","right":{"value":1}}`,
			`condition.left.indicator.name: missing`},
		{"intraday indicator we do not compute",
			`{"left":{"indicator":{"name":"willr","interval":"5min"}},"op":"gt","right":{"value":1}}`,
			`condition.left.indicator.name: indicator "willr" is not supported on intraday intervals`},
		{"unknown output",
			`{"left":{"indicator":{"name":"macd","interval":"5min","output":"nope"}},"op":"gt","right":{"value":1}}`,
			`condition.left.indicator.output: indicator "macd" has no output "nope"`},
		{"field without a key", `{"left":{"field":"earnings"},"op":"gt","right":{"value":1}}`, `condition.left.field: path "earnings" needs an endpoint and a key`},
		{"field not a string", `{"left":{"field":5},"op":"gt","right":{"value":1}}`, `condition.left.field: must be a string`},
		{"bad stream param",
			`{"left":{"indicator":{"name":"rsi","interval":"1min","time_period":0}},"op":"lt","right":{"value":30}}`,
			`condition.left.indicator: rsi: time_period must be a whole number`},
		{"unknown param of a known indicator",
			`{"left":{"indicator":{"name":"sma","interval":"1day","fast_period":5}},"op":"gt","right":{"value":1}}`,
			`condition.left.indicator: sma: unknown param "fast_period"`},
		{"reserved param of a known indicator",
			`{"left":{"indicator":{"name":"sma","interval":"1day","outputsize":5}},"op":"gt","right":{"value":1}}`,
			`condition.left.indicator.outputsize: reserved`},
		{"reserved API param",
			`{"left":{"indicator":{"name":"willr","interval":"1day","apikey":"x"}},"op":"gt","right":{"value":1}}`,
			`condition.left.indicator.apikey: reserved`},
		{"field endpoint not allowed",
			`{"left":{"field":"api_usage.current_usage"},"op":"gt","right":{"value":1}}`,
			`condition.left.field: endpoint "api_usage" is not a fundamentals endpoint`},
		{"1day mixed with intraday",
			`{"all":[{"left":{"indicator":{"name":"rsi","interval":"1day"}},"op":"gt","right":{"value":1}},` +
				`{"left":{"indicator":{"name":"rsi","interval":"5min"}},"op":"gt","right":{"value":1}}]}`,
			`condition: mixes daily data`},
		{"field mixed with intraday",
			`{"all":[{"left":{"field":"statistics.a.b"},"op":"gt","right":{"value":1}},` +
				`{"left":{"indicator":{"name":"rsi","interval":"5min"}},"op":"gt","right":{"value":1}}]}`,
			`condition: mixes daily data`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Parse([]byte(tt.raw))
			if err == nil {
				t.Fatalf("want an error containing %q, got nil", tt.want)
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error %q\ndoes not contain %q", err, tt.want)
			}
			// Every reason also says how to fix it.
			if !strings.Contains(err.Error(), "; ") {
				t.Fatalf("error %q has no fix after \"; \"", err)
			}
		})
	}
}

func TestParseTreeOrder(t *testing.T) {
	c, err := Parse([]byte(`{"all":[
		{"any":[
			{"left":{"price":{}},"op":"gt","right":{"value":1}},
			{"left":{"price":{}},"op":"lt","right":{"value":5}}]},
		{"left":{"price":{}},"op":"crosses_above","right":{"value":2}}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Comparisons) != 3 {
		t.Fatalf("comparisons = %d, want 3", len(c.Comparisons))
	}
	got := []int{
		c.Root.All[0].Any[0].Cmp.Index,
		c.Root.All[0].Any[1].Cmp.Index,
		c.Root.All[1].Cmp.Index,
	}
	for i, idx := range got {
		if idx != i || c.Comparisons[i].Index != i {
			t.Fatalf("comparison %d has index %d", i, idx)
		}
	}
	if c.Comparisons[2].OpName != "crosses_above" {
		t.Fatalf("op name = %q", c.Comparisons[2].OpName)
	}
}

func TestParseKind(t *testing.T) {
	tests := []struct {
		name       string
		raw        string
		kind       Kind
		indicators int
		fields     []string
	}{
		{"V07 daily indicator", `{"left":{"indicator":{"name":"rsi","interval":"1day","time_period":14}},"op":"lt","right":{"value":30}}`, Daily, 1, nil},
		{"news", `{"news":{}}`, News, 0, nil},
		{"V08 price only", `{"left":{"price":{}},"op":"crosses_above","right":{"value":1.085}}`, Stream, 0, nil},
		{"stream indicator", `{"left":{"indicator":{"name":"rsi","interval":"5min","time_period":14}},"op":"lt","right":{"value":40}}`, Stream, 1, nil},
		{"any API indicator on 1day", `{"left":{"indicator":{"name":"willr","interval":"1day"}},"op":"lt","right":{"value":40}}`, Daily, 1, nil},
		{"field compared with field",
			`{"left":{"field":"earnings.earnings.0.eps_actual"},"op":"gt","right":{"field":"earnings.earnings.0.eps_estimate"}}`,
			Daily, 0, []string{"earnings.earnings.0.eps_actual", "earnings.earnings.0.eps_estimate"}},
		{"same indicator twice is one spec",
			`{"all":[{"left":{"indicator":{"name":"sma","interval":"1h","time_period":20}},"op":"gt","right":{"value":1}},` +
				`{"left":{"price":{}},"op":"crosses_above","right":{"indicator":{"time_period":20.0,"interval":"1h","name":"SMA"}}}]}`,
			Stream, 1, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, err := Parse([]byte(tt.raw))
			if err != nil {
				t.Fatal(err)
			}
			if c.Kind != tt.kind {
				t.Errorf("kind = %q, want %q", c.Kind, tt.kind)
			}
			if len(c.Indicators) != tt.indicators {
				t.Errorf("indicators = %v, want %d", c.Indicators, tt.indicators)
			}
			if strings.Join(c.Fields, ",") != strings.Join(tt.fields, ",") {
				t.Errorf("fields = %v, want %v", c.Fields, tt.fields)
			}
		})
	}
}

func TestIndicatorSpecKeyIsCanonical(t *testing.T) {
	a, err := Parse([]byte(`{"left":{"indicator":{"name":"bbands","interval":"5min","sd":2,"time_period":20}},"op":"gt","right":{"value":1}}`))
	if err != nil {
		t.Fatal(err)
	}
	b, err := Parse([]byte(`{"left":{"indicator":{"time_period":20.0,"interval":"5min","sd":"2","name":"BBANDS","output":"upper_band"}},"op":"gt","right":{"value":1}}`))
	if err != nil {
		t.Fatal(err)
	}
	if ka, kb := a.Indicators[0].Key(), b.Indicators[0].Key(); ka != kb {
		t.Fatalf("keys differ:\n%s\n%s", ka, kb)
	}
}

// Known indicators get their default output on 1day too, so the daily path
// knows which API value to read.
func TestDailyKnownIndicatorOutput(t *testing.T) {
	c, err := Parse([]byte(`{"left":{"indicator":{"name":"bbands","interval":"1day"}},"op":"gt","right":{"value":1}}`))
	if err != nil {
		t.Fatal(err)
	}
	if got := c.Indicators[0].Output; got != "upper_band" {
		t.Fatalf("output = %q, want upper_band", got)
	}
	if _, err := Parse([]byte(`{"left":{"indicator":{"name":"macd","interval":"1day","output":"nope"}},"op":"gt","right":{"value":1}}`)); err == nil {
		t.Fatal("an unknown output of a known indicator must be rejected on 1day too")
	}
}
