package condition

import (
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/bardrop/alert-engine/app/indicator"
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
			`condition.left.indicator.fast_period: sma has no parameter "fast_period"; use one of: series_type, time_period`},
		// A 1day indicator is checked against the API's own list. The API
		// ignores an unknown param and swaps a bad choice for its default
		// without a word, so both must fail here.
		{"1day unknown indicator",
			`{"left":{"indicator":{"name":"zzz_not_real","interval":"1day"}},"op":"gt","right":{"value":1}}`,
			`condition.left.indicator.name: unknown indicator "zzz_not_real"; use one of: acos, ad, add`},
		{"1day unknown output",
			`{"left":{"indicator":{"name":"stoch","interval":"1day","output":"nope"}},"op":"gt","right":{"value":1}}`,
			`condition.left.indicator.output: indicator "stoch" has no output "nope"; use one of: slow_d, slow_k`},
		{"1day misspelled param",
			`{"left":{"indicator":{"name":"adx","interval":"1day","time_perod":5}},"op":"gt","right":{"value":1}}`,
			`condition.left.indicator.time_perod: adx has no parameter "time_perod"`},
		{"1day period above 800",
			`{"left":{"indicator":{"name":"rsi","interval":"1day","time_period":801}},"op":"gt","right":{"value":1}}`,
			`condition.left.indicator.time_period: must be a whole number from 1 to 800, got "801"`},
		{"1day period 0",
			`{"left":{"indicator":{"name":"stoch","interval":"1day","fast_k_period":0}},"op":"gt","right":{"value":1}}`,
			`condition.left.indicator.fast_k_period: must be a whole number from 1 to 800, got "0"`},
		{"1day decimal whole number",
			`{"left":{"indicator":{"name":"keltner","interval":"1day","multiplier":1.5}},"op":"gt","right":{"value":1}}`,
			`condition.left.indicator.multiplier: must be a whole number from 1 to 800, got "1.5"`},
		{"1day bad choice",
			`{"left":{"indicator":{"name":"bbands","interval":"1day","ma_type":"FOO"}},"op":"gt","right":{"value":1}}`,
			`condition.left.indicator.ma_type: "FOO" is not a choice; use one of: SMA, EMA, WMA, DEMA, TEMA, TRIMA, KAMA, MAMA, T3MA`},
		{"1day bad series_type",
			`{"left":{"indicator":{"name":"rsi","interval":"1day","series_type":"foo"}},"op":"gt","right":{"value":1}}`,
			`condition.left.indicator.series_type: "foo" is not a choice; use one of: open, high, low, close, volume`},
		{"1day bad bool",
			`{"left":{"indicator":{"name":"dpo","interval":"1day","centered":"maybe"}},"op":"gt","right":{"value":1}}`,
			`condition.left.indicator.centered: must be true or false, got "maybe"`},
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

// The API computes 1day indicators, so its own rules apply there, not the
// stream's: what the API takes is accepted, in the spelling the API uses.
func TestDailyIndicatorsFollowTheAPI(t *testing.T) {
	tests := []struct {
		name      string
		indicator string // the indicator object
		params    map[string]string
		output    string // "" means the first line of the API's answer
	}{
		{"a choice in any case", `{"name":"bbands","interval":"1day","ma_type":"ema"}`,
			map[string]string{"ma_type": "EMA"}, "upper_band"},
		{"volume, though the API's list leaves it out", `{"name":"rsi","interval":"1day","series_type":"Volume"}`,
			map[string]string{"series_type": "volume"}, "rsi"},
		{"a JSON bool", `{"name":"dpo","interval":"1day","centered":true}`,
			map[string]string{"centered": "true"}, ""},
		{"an indicator the list marks disabled", `{"name":"sin","interval":"1day"}`,
			map[string]string{}, ""},
		{"several lines and no output", `{"name":"stoch","interval":"1day"}`,
			map[string]string{}, ""},
		{"an output in any case", `{"name":"stoch","interval":"1day","output":"SLOW_D"}`,
			map[string]string{}, "slow_d"},
		{"a number past the list's range", `{"name":"bbands","interval":"1day","sd":60}`,
			map[string]string{"sd": "60"}, "upper_band"},
		{"the largest period", `{"name":"rsi","interval":"1day","time_period":800}`,
			map[string]string{"time_period": "800"}, "rsi"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, err := Parse([]byte(`{"left":{"indicator":` + tt.indicator + `},"op":"gt","right":{"value":1}}`))
			if err != nil {
				t.Fatal(err)
			}
			spec := c.Indicators[0]
			if !maps.Equal(spec.Params, tt.params) || spec.Output != tt.output {
				t.Fatalf("params %v, output %q; want %v, %q", spec.Params, spec.Output, tt.params, tt.output)
			}
		})
	}
}

// The stream computes its indicators itself. Each must be one the API knows,
// with the same outputs, so a rule reads the same line on 1min and on 1day.
func TestStreamIndicatorsMatchTheAPIList(t *testing.T) {
	if n := len(apiIndicators); n < 100 {
		t.Fatalf("the API list has %d indicators, want the whole list (112 on 2026-12-12)", n)
	}
	for _, name := range indicator.Names() {
		api, ok := apiIndicators[name]
		if !ok {
			t.Errorf("%s is not in the API list", name)
			continue
		}
		got := slices.Sorted(maps.Keys(api.Outputs))
		want := slices.Sorted(slices.Values(indicator.Outputs(name)))
		if !slices.Equal(got, want) {
			t.Errorf("%s outputs: API %v, stream %v", name, got, want)
		}
	}
}
