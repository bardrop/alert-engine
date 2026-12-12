package daily

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bardrop/alert-engine/app/condition"
	"github.com/bardrop/alert-engine/app/market"
	"github.com/bardrop/alert-engine/app/rule"
)

// fixtureSource serves the closed daily candles, RSI(14), SMA(20) and
// earnings that Twelve Data returned on 2026-12-12 (evals/public_candles.json).
type fixtureSource struct {
	Candles map[string][]struct {
		Date  string  `json:"date"`
		Close float64 `json:"close"`
		RSI14 float64 `json:"rsi_14"`
		SMA20 float64 `json:"sma_20"`
	} `json:"candles"`
	Earnings map[string]any `json:"earnings"`
}

func loadFixture(t *testing.T) *fixtureSource {
	t.Helper()
	raw, err := os.ReadFile("testdata/public_candles.json")
	if err != nil {
		t.Fatal(err)
	}
	var f fixtureSource
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatal(err)
	}
	return &f
}

func (f *fixtureSource) TimeSeries(_ context.Context, symbol, interval string, n int) ([]market.Candle, error) {
	rows, ok := f.Candles[symbol]
	if !ok || interval != "1day" {
		return nil, &market.APIError{Code: 400, Message: "**symbol** not found"}
	}
	rows = rows[max(0, len(rows)-n):]
	out := make([]market.Candle, len(rows))
	for i, r := range rows {
		start, _ := time.Parse(time.DateOnly, r.Date)
		out[i] = market.Candle{Start: start, Date: r.Date, Close: r.Close}
	}
	return out, nil
}

func (f *fixtureSource) Indicator(_ context.Context, symbol, name, interval string, params map[string]string, n int) ([]market.Point, error) {
	rows := f.Candles[symbol]
	rows = rows[max(0, len(rows)-n):]
	var out []market.Point
	for _, r := range rows {
		switch {
		case name == "rsi" && params["time_period"] == "14":
			out = append(out, market.Point{Datetime: r.Date, Values: map[string]float64{"rsi": r.RSI14}})
		case name == "sma" && params["time_period"] == "20":
			out = append(out, market.Point{Datetime: r.Date, Values: map[string]float64{"sma": r.SMA20}})
		default:
			return nil, fmt.Errorf("fixture has no %s %v", name, params)
		}
	}
	return out, nil
}

func (f *fixtureSource) Fundamentals(_ context.Context, endpoint, symbol string) (any, error) {
	if doc, ok := f.Earnings[symbol]; ok && endpoint == "earnings" {
		return doc, nil
	}
	return nil, &market.APIError{Code: 404, Message: "not available for this symbol"}
}

type publicCase struct {
	ID       string          `json:"id"`
	Rule     json.RawMessage `json:"rule"`
	Days     int             `json:"days"`
	Expected []struct {
		Symbol string `json:"symbol"`
		Date   string `json:"date"`
	} `json:"expected"`
}

// Every public daily (D01-D13) and fundamentals (F01-F03) case, replayed on
// the fixture data, gives exactly the expected firings.
func TestBacktestPublicCases(t *testing.T) {
	raw, err := os.ReadFile("testdata/public_cases.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases struct {
		Daily        []publicCase `json:"daily"`
		Fundamentals []publicCase `json:"fundamentals"`
	}
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	svc := NewService(loadFixture(t))
	for _, c := range append(cases.Daily, cases.Fundamentals...) {
		t.Run(c.ID, func(t *testing.T) {
			r := mustRule(t, c.Rule)
			hits, _, err := svc.Backtest(context.Background(), r, c.Days)
			if err != nil {
				t.Fatal(err)
			}
			var got, want []string
			for _, h := range hits {
				got = append(got, h.Symbol+" "+h.Date)
			}
			for _, e := range c.Expected {
				want = append(want, e.Symbol+" "+e.Date)
			}
			slices.Sort(got)
			slices.Sort(want)
			if !slices.Equal(got, want) {
				t.Fatalf("hits\n got %v\nwant %v", got, want)
			}
		})
	}
}

func TestBacktestRejectsIntraday(t *testing.T) {
	svc := NewService(loadFixture(t))
	r := mustRule(t, []byte(`{"name":"x","symbols":["AAPL"],"condition":{"left":{"indicator":{"name":"rsi","interval":"5min"}},"op":"lt","right":{"value":30}}}`))
	_, _, err := svc.Backtest(context.Background(), r, 30)
	var verr *ValidationError
	if !errors.As(err, &verr) || !strings.Contains(err.Error(), "interval 5min is intraday") {
		t.Fatalf("err = %v, want a ValidationError about the intraday interval", err)
	}
}

// EVAL: symbols have no price history: their ticks come only from
// POST /eval/ticks. A backtest on one says so instead of asking the API.
func TestBacktestRejectsEvalSymbols(t *testing.T) {
	svc := NewService(loadFixture(t))
	r := mustRule(t, []byte(`{"name":"x","symbols":["AAPL","EVAL:A"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":0}}}`))
	_, _, err := svc.Backtest(context.Background(), r, 30)
	var verr *ValidationError
	if !errors.As(err, &verr) || !strings.Contains(err.Error(), "EVAL:A") {
		t.Fatalf("err = %v, want a ValidationError naming EVAL:A", err)
	}
}

func TestBacktestRejectsNews(t *testing.T) {
	svc := NewService(loadFixture(t))
	r := mustRule(t, []byte(`{"name":"x","symbols":["AAPL"],"condition":{"news":{}}}`))
	_, _, err := svc.Backtest(context.Background(), r, 30)
	var verr *ValidationError
	if !errors.As(err, &verr) || !strings.Contains(err.Error(), "news rule") {
		t.Fatalf("err = %v, want a ValidationError about news rules", err)
	}
}

// A backtest reports an indicator the API refuses, so the endpoint can say
// what to fix, instead of replaying without it.
func TestBacktestReportsARefusedIndicator(t *testing.T) {
	refusal := &market.APIError{Code: 400, Message: "invalid indicator"}
	svc := NewService(&failingSource{Source: loadFixture(t), name: "willr", err: refusal})
	r := mustRule(t, []byte(`{"name":"x","symbols":["AAPL"],"condition":{"left":{"indicator":{"name":"willr","interval":"1day"}},"op":"gt","right":{"value":0}}}`))
	_, _, err := svc.Backtest(context.Background(), r, 30)
	if apiErr, ok := errors.AsType[*market.APIError](err); !ok || apiErr.Code != 400 {
		t.Fatalf("err = %v, want the API's 400", err)
	}
}

// A rule on an indicator with several lines and no "output" reads the first
// line of the API's answer, as the spec says: slow_k for stoch.
func TestBacktestReadsTheFirstLine(t *testing.T) {
	svc := NewService(stochSource{loadFixture(t)})
	r := mustRule(t, []byte(`{"name":"x","symbols":["AAPL"],"condition":{"left":{"indicator":{"name":"stoch","interval":"1day"}},"op":"gt","right":{"value":50}}}`))
	hits, _, err := svc.Backtest(context.Background(), r, 30)
	if err != nil {
		t.Fatal(err)
	}
	last := loadFixture(t).Candles["AAPL"]
	if len(hits) != 1 || hits[0].Date != last[len(last)-1].Date || hits[0].Values["stoch(1day)"] != 90 {
		t.Fatalf("hits = %+v, want one firing on the last day, reading slow_k (90)", hits)
	}
}

// stochSource answers stoch with slow_k 90 on the last day and 10 before
// it, and slow_d the other way round: the two lines fire on different days.
type stochSource struct{ *fixtureSource }

func (s stochSource) Indicator(ctx context.Context, symbol, name, interval string, params map[string]string, n int) ([]market.Point, error) {
	if name != "stoch" {
		return s.fixtureSource.Indicator(ctx, symbol, name, interval, params, n)
	}
	candles, err := s.TimeSeries(ctx, symbol, interval, n)
	if err != nil {
		return nil, err
	}
	points := make([]market.Point, len(candles))
	for i, c := range candles {
		k, d := 10.0, 90.0
		if i == len(candles)-1 {
			k, d = d, k
		}
		points[i] = market.Point{Datetime: c.Date, Values: map[string]float64{"slow_k": k, "slow_d": d}, First: "slow_k"}
	}
	return points, nil
}

func TestBacktestHitValues(t *testing.T) {
	svc := NewService(loadFixture(t))
	r := mustRule(t, []byte(`{"name":"x","symbols":["AAPL"],"condition":{"left":{"price":{}},"op":"crosses_above","right":{"value":355}}}`))
	hits, _, err := svc.Backtest(context.Background(), r, 30)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) == 0 || hits[0].Date != "2026-11-11" || hits[0].Values["price"] != 355.63 {
		t.Fatalf("hits = %+v, want the first on 2026-11-11 with price 355.63", hits)
	}
}

func TestLookupField(t *testing.T) {
	var stats any
	_ = json.Unmarshal([]byte(`{"meta":{},"statistics":{"valuations_metrics":{"trailing_pe":"31.5"}},
		"earnings":[{"surprise_prc":6.06}]}`), &stats)
	tests := []struct {
		path string
		want float64
		ok   bool
	}{
		{"earnings.earnings.0.surprise_prc", 6.06, true},
		{"statistics.valuations_metrics.trailing_pe", 31.5, true}, // under the endpoint's own key
		{"statistics.statistics.valuations_metrics.trailing_pe", 31.5, true},
		{"earnings.earnings.5.surprise_prc", 0, false},
		{"earnings.earnings.x.surprise_prc", 0, false},
		{"statistics.valuations_metrics", 0, false}, // an object, not a number
	}
	for _, tt := range tests {
		got, ok := lookupField(stats, tt.path)
		if ok != tt.ok || got != tt.want {
			t.Errorf("%s: got %v %v, want %v %v", tt.path, got, ok, tt.want, tt.ok)
		}
	}
}

func mustRule(t *testing.T, raw json.RawMessage) rule.Rule {
	t.Helper()
	var body struct {
		Symbols   []string        `json:"symbols"`
		Condition json.RawMessage `json:"condition"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatal(err)
	}
	c, err := condition.Parse(body.Condition)
	if err != nil {
		t.Fatal(err)
	}
	return rule.Rule{ID: "r_test", UserID: "u", Symbols: body.Symbols, Parsed: c, Kind: c.Kind}
}

// One backtest may not drain the shared credit budget.
func TestBacktestCreditCap(t *testing.T) {
	svc := NewService(loadFixture(t))
	symbols := make([]string, 60)
	for i := range symbols {
		symbols[i] = fmt.Sprintf(`"S%d"`, i)
	}
	r := mustRule(t, []byte(`{"name":"x","symbols":[`+strings.Join(symbols, ",")+`],"condition":
		{"left":{"price":{}},"op":"lt","right":{"indicator":{"name":"sma","interval":"1day","time_period":20}}}}`))
	_, _, err := svc.Backtest(context.Background(), r, 30)
	var verr *ValidationError
	if !errors.As(err, &verr) || !strings.Contains(err.Error(), "needs 120 API credits") {
		t.Fatalf("err = %v, want a ValidationError about 120 credits", err)
	}
}
