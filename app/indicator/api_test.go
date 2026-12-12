package indicator

import (
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"os"
	"slices"
	"strings"
	"testing"
)

// apiFixture is testdata/twelvedata_1min.json: about 500 closed 1min candles
// per symbol and the Twelve Data indicator values for the same candles.
type apiFixture struct {
	Series []struct {
		Symbol  string `json:"symbol"`
		Candles []struct {
			Datetime string  `json:"datetime"`
			Close    float64 `json:"close"`
		} `json:"candles"`
		Indicators []struct {
			Name   string                        `json:"name"`
			Params map[string]string             `json:"params"`
			Values map[string]map[string]float64 `json:"values"` // datetime -> output -> value
		} `json:"indicators"`
	} `json:"series"`
}

// TestMatchesTwelveData feeds the fixture closes and checks every value
// against the API. The task needs 0.5%; we check 1e-6, because a wrong
// convention (say, EMA k = 2/n) can still land inside 0.5%.
// Run with -v to see the max errors.
func TestMatchesTwelveData(t *testing.T) {
	var fx apiFixture
	readJSON(t, "testdata/twelvedata_1min.json", &fx)
	for _, s := range fx.Series {
		for _, want := range s.Indicators {
			name := fmt.Sprint(strings.ReplaceAll(s.Symbol, "/", ""), " ", want.Name, " ", want.Params)
			t.Run(name, func(t *testing.T) {
				ind, err := New(want.Name, want.Params)
				if err != nil {
					t.Fatal(err)
				}
				maxErr := map[string]float64{}
				checked := 0
				for _, c := range s.Candles {
					ind.Add(c.Close)
					api, ok := want.Values[c.Datetime]
					if !ok {
						continue
					}
					checked++
					for out, w := range api {
						got, ok := ind.Value(out)
						if !ok {
							t.Fatalf("%s %s: no value", c.Datetime, out)
						}
						e := relErr(got, w)
						maxErr[out] = max(maxErr[out], e)
						if e > 1e-6 {
							t.Errorf("%s %s: got %v, API %v, relative error %.2e", c.Datetime, out, got, w, e)
						}
					}
					if want.Name == "bbands" {
						// The band width tells population from sample std (2.6% apart for n=20).
						up, _ := ind.Value("upper_band")
						low, _ := ind.Value("lower_band")
						e := relErr(up-low, api["upper_band"]-api["lower_band"])
						maxErr["width"] = max(maxErr["width"], e)
						if e > 1e-5 {
							t.Errorf("%s band width: got %v, API %v", c.Datetime, up-low, api["upper_band"]-api["lower_band"])
						}
					}
				}
				if checked == 0 || checked != len(want.Values) {
					t.Fatalf("checked %d of %d API values", checked, len(want.Values))
				}
				var parts []string
				for _, out := range slices.Sorted(maps.Keys(maxErr)) {
					parts = append(parts, fmt.Sprintf("%s %.1e", out, maxErr[out]))
				}
				t.Logf("%d values checked, max relative error: %s", checked, strings.Join(parts, ", "))
			})
		}
	}
}

// TestSMAMatchesPublicCandles checks SMA(20) on the AAPL daily closes from
// evals/public_candles.json against the API's sma_20 in the same file.
func TestSMAMatchesPublicCandles(t *testing.T) {
	var fx struct {
		Rows []struct {
			Date  string  `json:"date"`
			Close float64 `json:"close"`
			SMA20 float64 `json:"sma_20"`
		} `json:"rows"`
	}
	readJSON(t, "testdata/aapl_daily.json", &fx)
	ind, err := New("sma", map[string]string{"time_period": "20"})
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range fx.Rows {
		ind.Add(r.Close)
		got, ok := ind.Value("")
		if i < 19 {
			if ok {
				t.Errorf("%s: got %v before 20 closes", r.Date, got)
			}
			continue
		}
		if !ok || relErr(got, r.SMA20) > 1e-6 {
			t.Errorf("%s: got %v (ok=%v), want %v", r.Date, got, ok, r.SMA20)
		}
	}
}

func readJSON(t *testing.T, path string, v any) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, v); err != nil {
		t.Fatalf("%s: %v", path, err)
	}
}

func relErr(got, want float64) float64 {
	if want == 0 {
		return math.Abs(got)
	}
	return math.Abs(got-want) / math.Abs(want)
}
