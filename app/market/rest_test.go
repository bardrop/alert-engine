package market

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// testKey must never show up in errors or logs.
const testKey = "test-key-123"

// fetchedAt is when the real responses in testdata were fetched: earnings_aapl.json,
// macd_btcusd_1h.json and time_series_eurusd_1day.json. The AAPL time series are
// hand-made in the same shape.
const fetchedAt = "2026-12-12T09:21:40Z"

var rateLimited = reply{http.StatusTooManyRequests, []byte(`{"code":429,"message":"You have run out of API credits for the current minute.","status":"error"}`)}

func TestTimeSeries(t *testing.T) {
	tests := []struct {
		name     string
		file     string
		symbol   string
		interval string
		now      string
		n        int
		want     []Candle
	}{
		{
			name: "forex 1day in UTC drops today's open candle",
			file: "time_series_eurusd_1day.json", symbol: "EUR/USD", interval: "1day", now: fetchedAt, n: 5,
			want: []Candle{
				{Start: at("2026-12-10T00:00:00Z"), Date: "2026-12-10", Close: 1.07638},
				{Start: at("2026-12-11T00:00:00Z"), Date: "2026-12-11", Close: 1.07826},
			},
		},
		{
			// 03:00 UTC on Dec 12 is still Dec 11 in New York, so Dec 11 is the open candle.
			name: "stock 1day uses the date in New York",
			file: "time_series_aapl_1day.json", symbol: "AAPL", interval: "1day", now: "2026-12-12T03:00:00Z", n: 2,
			want: []Candle{
				{Start: at("2026-12-09T05:00:00Z"), Date: "2026-12-09", Close: 357.02},
				{Start: at("2026-12-10T05:00:00Z"), Date: "2026-12-10", Close: 358.71001},
			},
		},
		{
			// 20:45 UTC is 15:45 in New York, so the 15:30 candle is open.
			name: "stock 1h in New York time drops the open hour",
			file: "time_series_aapl_1h.json", symbol: "AAPL", interval: "1h", now: "2026-12-11T20:45:00Z", n: 2,
			want: []Candle{
				{Start: at("2026-12-11T18:30:00Z"), Date: "2026-12-11", Close: 359.92},
				{Start: at("2026-12-11T19:30:00Z"), Date: "2026-12-11", Close: 360.85001},
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sleepUntil(tc.now)
				api := &fakeAPI{replies: []reply{fixture(t, tc.file)}}
				c := newTestClient(t, 10, api)

				got, err := c.TimeSeries(t.Context(), tc.symbol, tc.interval, tc.n)
				if err != nil {
					t.Fatal(err)
				}
				if !slices.EqualFunc(got, tc.want, sameCandle) {
					t.Errorf("got  %v\nwant %v", got, tc.want)
				}
				want := url.Values{"symbol": {tc.symbol}, "interval": {tc.interval}, "outputsize": {"33"}, "apikey": {testKey}}
				api.wantRequest(t, 0, "/time_series", want)
			})
		})
	}
}

func TestIndicator(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sleepUntil(fetchedAt) // the 09:00 candle is still open
		api := &fakeAPI{replies: []reply{fixture(t, "macd_btcusd_1h.json")}}
		c := newTestClient(t, 10, api)

		params := map[string]string{"fast_period": "12", "slow_period": "26", "signal_period": "9"}
		got, err := c.Indicator(t.Context(), "BTC/USD", "macd", "1h", params, 2)
		if err != nil {
			t.Fatal(err)
		}
		want := []Point{
			{Datetime: "2026-12-12 07:00:00", Values: map[string]float64{"macd": 120.55809, "macd_signal": 9.030587, "macd_hist": 111.5275}, First: "macd"},
			{Datetime: "2026-12-12 08:00:00", Values: map[string]float64{"macd": 133.94374, "macd_signal": 34.013217, "macd_hist": 99.93052}, First: "macd"},
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("got  %v\nwant %v", got, want)
		}
		api.wantRequest(t, 0, "/macd", url.Values{
			"symbol": {"BTC/USD"}, "interval": {"1h"}, "outputsize": {"33"}, "apikey": {testKey},
			"fast_period": {"12"}, "slow_period": {"26"}, "signal_period": {"9"},
		})
	})
}

// A rule without "output" reads the indicator's first line, so each point
// names it, in the order the API sent the lines: stoch sends slow_k, then
// slow_d, and neither is named like the indicator.
func TestIndicatorFirstLine(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sleepUntil(fetchedAt)
		c := newTestClient(t, 10, &fakeAPI{replies: []reply{fixture(t, "stoch_aapl_1day.json")}})
		got, err := c.Indicator(t.Context(), "AAPL", "stoch", "1day", nil, 3)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 3 {
			t.Fatalf("got %d points, want 3", len(got))
		}
		for _, p := range got {
			if p.First != "slow_k" {
				t.Errorf("%s: first line %q, want slow_k", p.Datetime, p.First)
			}
		}
	})
}

func TestAPIError(t *testing.T) {
	tests := []struct {
		name  string
		reply reply
		code  int
		want  string
	}{
		{
			name:  "status error in a 200",
			reply: reply{http.StatusOK, []byte(`{"code":400,"message":"**symbol** not found: NOPE/USD","status":"error"}`)},
			code:  400,
			want:  "twelvedata: /rsi NOPE/USD: **symbol** not found: NOPE/USD",
		},
		{
			name:  "HTTP error without JSON",
			reply: reply{http.StatusBadGateway, []byte("<html>Bad Gateway</html>")},
			code:  502,
			want:  "twelvedata: /rsi NOPE/USD: 502 Bad Gateway",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			api := &fakeAPI{replies: []reply{tc.reply}}
			c := newTestClient(t, 10, api)

			for range 2 { // errors are not cached
				_, err := c.Indicator(t.Context(), "NOPE/USD", "rsi", "1day", map[string]string{"time_period": "14"}, 5)
				if err == nil || err.Error() != tc.want {
					t.Fatalf("err = %v, want %q", err, tc.want)
				}
				if apiErr, ok := errors.AsType[*APIError](err); !ok || apiErr.Code != tc.code {
					t.Errorf("err = %#v, want an *APIError with code %d", err, tc.code)
				}
			}
			if n := api.count(); n != 2 {
				t.Errorf("%d requests, want 2", n)
			}
		})
	}
}

func TestRejected(t *testing.T) {
	tests := []struct {
		err  error
		want bool
	}{
		{&APIError{Code: 400, Message: "**symbol** not found"}, true},
		{&APIError{Code: 403, Message: "not in your plan"}, true},
		{wrap("/rsi", "AAPL", &APIError{Code: 404, Message: "not found"}), true},
		{&APIError{Code: 429, Message: "out of credits"}, false},
		{&APIError{Code: 500, Message: "internal error"}, false},
		{&APIError{Code: 502, Message: "502 Bad Gateway"}, false},
		{&APIError{Code: 0, Message: "no code"}, false},
		{errors.New("connection refused"), false},
		{context.DeadlineExceeded, false},
		{nil, false},
	}
	for _, tt := range tests {
		if got := Rejected(tt.err); got != tt.want {
			t.Errorf("Rejected(%v) = %v, want %v", tt.err, got, tt.want)
		}
	}
}

func TestRetryAfter429InTheNextMinute(t *testing.T) {
	tests := []struct {
		name    string
		limited reply
	}{
		{"HTTP 429", rateLimited},
		{"code 429 in a 200", reply{http.StatusOK, rateLimited.body}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sleepUntil(fetchedAt)
				api := &fakeAPI{replies: []reply{tc.limited, fixture(t, "time_series_eurusd_1day.json")}}
				c := newTestClient(t, 610, api)
				var logs bytes.Buffer
				c.log = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

				got, err := c.TimeSeries(t.Context(), "EUR/USD", "1day", 2)
				if err != nil {
					t.Fatal(err)
				}
				if len(got) != 2 {
					t.Errorf("got %d candles, want 2", len(got))
				}
				api.wantTimes(t, fetchedAt, "2026-12-12T09:22:00Z")
				if !strings.Contains(logs.String(), "level=WARN") {
					t.Errorf("no warning logged for the 429:\n%s", logs.String())
				}
				if strings.Contains(logs.String(), testKey) {
					t.Errorf("logs show the API key:\n%s", logs.String())
				}
			})
		})
	}
}

func TestGiveUpAfterTwoRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sleepUntil(fetchedAt)
		api := &fakeAPI{replies: []reply{rateLimited}}
		c := newTestClient(t, 610, api)

		_, err := c.TimeSeries(t.Context(), "EUR/USD", "1day", 2)
		if apiErr, ok := errors.AsType[*APIError](err); !ok || apiErr.Code != http.StatusTooManyRequests {
			t.Fatalf("err = %v, want the 429", err)
		}
		api.wantTimes(t, fetchedAt, "2026-12-12T09:22:00Z", "2026-12-12T09:23:00Z")
	})
}

func TestEveryRequestSpendsACredit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sleepUntil(fetchedAt)
		api := &fakeAPI{replies: []reply{fixture(t, "earnings_aapl.json")}}
		c := newTestClient(t, 1, api)

		for _, symbol := range []string{"AAPL", "MSFT"} {
			if _, err := c.Fundamentals(t.Context(), "earnings", symbol); err != nil {
				t.Fatal(err)
			}
		}
		api.wantTimes(t, fetchedAt, "2026-12-12T09:22:00Z")
	})
}

func TestCache(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sleepUntil("2026-12-12T23:59:00Z")
		api := &fakeAPI{replies: []reply{fixture(t, "time_series_eurusd_1day.json")}}
		c := newTestClient(t, 10, api)
		series := func() []Candle {
			t.Helper()
			got, err := c.TimeSeries(t.Context(), "EUR/USD", "1day", 5)
			if err != nil {
				t.Fatal(err)
			}
			return got
		}

		first := series()
		time.Sleep(CacheTTL - time.Minute) // now Dec 13, but the cached Dec 12 candle was open when fetched
		if again := series(); !slices.EqualFunc(again, first, sameCandle) {
			t.Errorf("cached call got %v, want %v", again, first)
		}
		if n := api.count(); n != 1 {
			t.Fatalf("%d requests, want 1: the second call should come from the cache", n)
		}
		time.Sleep(time.Minute)
		series()
		if n := api.count(); n != 2 {
			t.Errorf("%d requests, want 2: the entry should expire after %v", n, CacheTTL)
		}
	})
}

// Callers that ask for the same thing at the same time share one request.
func TestCallsInFlightAreShared(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sleepUntil(fetchedAt)
		api := &fakeAPI{replies: []reply{fixture(t, "time_series_eurusd_1day.json")}, delay: 300 * time.Millisecond}
		c := newTestClient(t, 610, api)

		var wg sync.WaitGroup
		for range 50 {
			wg.Go(func() {
				if got, err := c.TimeSeries(t.Context(), "EUR/USD", "1day", 2); err != nil || len(got) != 2 {
					t.Errorf("got %d candles (%v), want 2", len(got), err)
				}
			})
		}
		wg.Wait()
		if n := api.count(); n != 1 {
			t.Errorf("%d requests, want 1: callers at the same time should share one", n)
		}
	})
}

// Clients that share a cache share its responses: each keeps its own budget,
// but none pays for what another has just fetched.
func TestClientsShareACache(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sleepUntil(fetchedAt)
		cache := NewCache()
		first := &fakeAPI{replies: []reply{fixture(t, "time_series_eurusd_1day.json")}}
		second := &fakeAPI{replies: []reply{fixture(t, "time_series_eurusd_1day.json")}}
		a := newTestClientWithCache(t, 10, first, cache)
		b := newTestClientWithCache(t, 10, second, cache)

		want, err := a.TimeSeries(t.Context(), "EUR/USD", "1day", 2)
		if err != nil {
			t.Fatal(err)
		}
		got, err := b.TimeSeries(t.Context(), "EUR/USD", "1day", 2)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.EqualFunc(got, want, sameCandle) {
			t.Errorf("got %v, want %v", got, want)
		}
		if n := second.count(); n != 0 {
			t.Errorf("the second client made %d requests, want 0: the first one's response is in the shared cache", n)
		}
	})
}

// A caller that leaves gets its own error at once, and the callers that share
// its request still get the response.
func TestCallerThatLeavesDoesNotFailTheOthers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sleepUntil(fetchedAt)
		api := &fakeAPI{replies: []reply{fixture(t, "time_series_eurusd_1day.json")}, delay: 300 * time.Millisecond}
		c := newTestClient(t, 10, api)
		ask := func(ctx context.Context, done chan<- error) {
			_, err := c.TimeSeries(ctx, "EUR/USD", "1day", 2)
			done <- err
		}

		ctx, leave := context.WithCancel(t.Context())
		left, stayed := make(chan error, 1), make(chan error, 1)
		go ask(ctx, left) // starts the request
		synctest.Wait()
		go ask(t.Context(), stayed) // joins it
		synctest.Wait()
		leave()
		if err := <-left; !errors.Is(err, context.Canceled) {
			t.Errorf("the caller that left got %v, want context.Canceled", err)
		}
		if err := <-stayed; err != nil {
			t.Errorf("the caller that stayed got %v, want the candles", err)
		}
		if n := api.count(); n != 1 {
			t.Errorf("%d requests, want 1", n)
		}
	})
}

// A request whose callers all leave after its credit is spent still finishes
// and fills the cache: the credit is gone anyway, so the next caller gets the
// response for free.
func TestRequestEveryoneLeftStillFillsTheCache(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sleepUntil(fetchedAt)
		api := &fakeAPI{replies: []reply{fixture(t, "time_series_eurusd_1day.json")}, delay: 300 * time.Millisecond}
		c := newTestClient(t, 10, api)

		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		if _, err := c.TimeSeries(ctx, "EUR/USD", "1day", 2); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v, want the deadline", err)
		}
		time.Sleep(time.Second) // the request finishes meanwhile
		if _, err := c.TimeSeries(t.Context(), "EUR/USD", "1day", 2); err != nil {
			t.Fatal(err)
		}
		if n := api.count(); n != 1 {
			t.Errorf("%d requests, want 1: the response no one waited for should be cached", n)
		}
	})
}

// A request whose callers all leave while it waits for a credit stops: it
// would spend the credit for no one, and callers that ask and leave at once
// could drain the budget.
func TestRequestEveryoneLeftBeforeItsCreditSpendsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sleepUntil(fetchedAt)
		api := &fakeAPI{replies: []reply{fixture(t, "time_series_eurusd_1day.json")}}
		c := newTestClient(t, 1, api)
		if _, err := c.TimeSeries(t.Context(), "EUR/USD", "1day", 2); err != nil { // spends this minute's credit
			t.Fatal(err)
		}

		// The caller leaves before the next minute. A cancel, not a deadline:
		// a deadline before the next credit fails at once (ErrNoCredits).
		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(10*time.Second, cancel)
		if _, err := c.TimeSeries(ctx, "AAPL", "1day", 2); !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want the cancel", err)
		}
		time.Sleep(2 * time.Minute)
		if n := api.count(); n != 1 {
			t.Errorf("%d requests, want 1: no one waited for the second", n)
		}
	})
}

// A caller that comes after everyone left a request waiting for a credit
// starts a new one, and gets the response.
func TestCallerAfterAStoppedRequestStartsANewOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sleepUntil(fetchedAt)
		api := &fakeAPI{replies: []reply{fixture(t, "time_series_eurusd_1day.json"), fixture(t, "time_series_aapl_1day.json")}}
		c := newTestClient(t, 1, api)
		if _, err := c.TimeSeries(t.Context(), "EUR/USD", "1day", 2); err != nil { // spends this minute's credit
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context()) // leaves before the next minute
		time.AfterFunc(10*time.Second, cancel)
		if _, err := c.TimeSeries(ctx, "AAPL", "1day", 2); !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want the cancel", err)
		}

		got, err := c.TimeSeries(t.Context(), "AAPL", "1day", 2)
		if err != nil || len(got) != 2 {
			t.Fatalf("got %d candles (%v), want 2", len(got), err)
		}
		if n := api.count(); n != 2 {
			t.Errorf("%d requests, want 2", n)
		}
	})
}

// A request that all callers left after its credit was spent, and that fails
// after a new one took its place, leaves the new one for later callers to join.
func TestStoppedRequestDoesNotHideItsReplacement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sleepUntil(fetchedAt)
		failed := reply{http.StatusInternalServerError, []byte(`{"code":500,"message":"boom","status":"error"}`)}
		api := &fakeAPI{replies: []reply{failed, fixture(t, "time_series_eurusd_1day.json")}, delay: 300 * time.Millisecond}
		c := newTestClient(t, 610, api)
		series := func(ctx context.Context) error {
			_, err := c.TimeSeries(ctx, "EUR/USD", "1day", 2)
			return err
		}

		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		_ = series(ctx) // starts the first request, which fails at 300 ms, and leaves at 100 ms
		var wg sync.WaitGroup
		for _, at := range []time.Duration{50 * time.Millisecond, 250 * time.Millisecond} { // 150 ms: a new request; 350 ms: joins it
			wg.Go(func() {
				time.Sleep(at)
				if err := series(t.Context()); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		if n := api.count(); n != 2 {
			t.Errorf("%d requests, want 2: the last caller should join the second request", n)
		}
	})
}

// A caller that has already left starts no request: it would spend a credit
// for no one.
func TestCallerThatHasLeftAsksNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		api := &fakeAPI{replies: []reply{fixture(t, "time_series_eurusd_1day.json")}}
		c := newTestClient(t, 10, api)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := c.TimeSeries(ctx, "EUR/USD", "1day", 2); !errors.Is(err, context.Canceled) {
			t.Errorf("err = %v, want context.Canceled", err)
		}
		synctest.Wait() // a request started in the background would have arrived by now
		if n := api.count(); n != 0 {
			t.Errorf("%d requests, want 0", n)
		}
	})
}

// A client without a cache asks every time. The engine's warm-ups use one:
// each (symbol, interval) warms once, so caching them would only hold memory.
func TestClientWithoutCacheAsksEveryTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sleepUntil(fetchedAt)
		api := &fakeAPI{replies: []reply{fixture(t, "time_series_eurusd_1day.json")}}
		c := newTestClientWithCache(t, 10, api, nil)
		for range 2 {
			if _, err := c.TimeSeries(t.Context(), "EUR/USD", "1day", 2); err != nil {
				t.Fatal(err)
			}
		}
		if n := api.count(); n != 2 {
			t.Errorf("%d requests, want 2", n)
		}
	})
}

// A history asks for 31, 101 or 1001 closed rows, the first that covers n, so
// nearby lengths share one request; a longer one asks for n. Two more rows
// cover the open candle and a spare.
func TestHistorySizes(t *testing.T) {
	tests := []struct {
		n          int
		outputsize string
	}{
		{1, "33"}, {31, "33"}, {32, "103"}, {101, "103"}, {102, "1003"}, {1001, "1003"}, {1002, "1004"}, {1599, "1601"},
	}
	for _, tc := range tests {
		t.Run(strconv.Itoa(tc.n), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sleepUntil(fetchedAt)
				api := &fakeAPI{replies: []reply{fixture(t, "time_series_eurusd_1day.json")}}
				c := newTestClient(t, 10, api)
				if _, err := c.TimeSeries(t.Context(), "EUR/USD", "1day", tc.n); err != nil {
					t.Fatal(err)
				}
				api.wantRequest(t, 0, "/time_series", url.Values{
					"symbol": {"EUR/USD"}, "interval": {"1day"}, "outputsize": {tc.outputsize}, "apikey": {testKey},
				})
			})
		})
	}
}

// A shorter history comes from a longer one's cached response, cut to exactly
// the n rows asked for.
func TestShorterHistoryComesFromTheCache(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sleepUntil(fetchedAt)
		api := &fakeAPI{replies: []reply{dailySeries(40)}}
		c := newTestClient(t, 10, api)

		if _, err := c.TimeSeries(t.Context(), "EUR/USD", "1day", 31); err != nil {
			t.Fatal(err)
		}
		got, err := c.TimeSeries(t.Context(), "EUR/USD", "1day", 11)
		if err != nil {
			t.Fatal(err)
		}
		if n := api.count(); n != 1 {
			t.Errorf("%d requests, want 1: 11 rows fit in the cached 31", n)
		}
		closes := make([]float64, len(got))
		for i, candle := range got {
			closes[i] = candle.Close
		}
		// The last 11 closed days, oldest first: yesterday's candle closed at 101.
		if want := []float64{111, 110, 109, 108, 107, 106, 105, 104, 103, 102, 101}; !slices.Equal(closes, want) {
			t.Errorf("closes %v, want %v", closes, want)
		}
	})
}

func TestFundamentals(t *testing.T) {
	api := &fakeAPI{replies: []reply{fixture(t, "earnings_aapl.json")}}
	c := newTestClient(t, 10, api)

	got, err := c.Fundamentals(t.Context(), "earnings", "AAPL")
	if err != nil {
		t.Fatal(err)
	}
	doc, _ := got.(map[string]any)
	reports, _ := doc["earnings"].([]any)
	if len(reports) != 5 {
		t.Fatalf("got %d earnings reports, want 5: %v", len(reports), got)
	}
	if latest, _ := reports[0].(map[string]any); latest["date"] != "2026-11-02" || latest["surprise_prc"] != 6.06 {
		t.Errorf("latest report = %v, want date 2026-11-02 and surprise_prc 6.06", latest)
	}
	api.wantRequest(t, 0, "/earnings", url.Values{"symbol": {"AAPL"}, "apikey": {testKey}})
}

func TestPrice(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sleepUntil(fetchedAt)
		api := &fakeAPI{replies: []reply{{http.StatusOK, []byte(`{"price":"338.45001"}`)}}}
		c := newTestClient(t, 10, api)

		price, asOf, err := c.Price(t.Context(), "AAPL")
		if err != nil {
			t.Fatal(err)
		}
		if price != 338.45001 || !asOf.Equal(at(fetchedAt)) {
			t.Errorf("Price = %v as of %v, want 338.45001 as of %s", price, asOf, fetchedAt)
		}
		api.wantRequest(t, 0, "/price", url.Values{"symbol": {"AAPL"}, "apikey": {testKey}})
	})
}

func TestPriceErrors(t *testing.T) {
	tests := []struct {
		name string
		body string
		code int // of the *APIError; 0 means any other error
	}{
		{"unknown symbol", `{"code":404,"message":"**symbol** or **figi** parameter is missing or invalid.","status":"error"}`, 404},
		{"not a number", `{"price":"n/a"}`, 0},
		{"no price", `{}`, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := newTestClient(t, 10, &fakeAPI{replies: []reply{{http.StatusOK, []byte(tt.body)}}})
			_, _, err := c.Price(t.Context(), "NOPE")
			apiErr, isAPI := errors.AsType[*APIError](err)
			switch {
			case err == nil:
				t.Fatal("Price succeeded, want an error")
			case tt.code != 0 && (!isAPI || apiErr.Code != tt.code):
				t.Errorf("err = %v, want an APIError with code %d", err, tt.code)
			case tt.code == 0 && isAPI:
				t.Errorf("err = %v, want a decoding error", err)
			}
		})
	}
}

// press_releases_msft.json is a real response cut to three items, plus a
// made-up last item whose time cannot be read.
func TestPressReleases(t *testing.T) {
	api := &fakeAPI{replies: []reply{fixture(t, "press_releases_msft.json")}}
	c := newTestClient(t, 10, api)

	got, err := c.PressReleases(t.Context(), "MSFT", at("2026-11-01T09:30:00Z"), 2, 10)
	if err != nil {
		t.Fatal(err)
	}
	want := []Release{
		{ID: "20261208EN14596", Time: at("2026-12-08T13:30:00Z"), Title: "How Hyperlink InfoSystem Helps Enterprises Reduce AWS and Azure Cloud Costs in 2027"},
		{ID: "20261203FL11710", Time: at("2026-12-03T14:57:00Z"), Title: "Qtonic Quantum Corp Adds Retired General Who Helped Run the Pentagon's Networks, One Day After NSA Says Accelerate"},
		{ID: "20261202NY10969", Time: at("2026-12-02T22:37:00Z"), Title: "Microsoft announces quarterly dividend"},
	}
	if !slices.EqualFunc(got, want, func(a, b Release) bool {
		return a.ID == b.ID && a.Time.Equal(b.Time) && a.Time.Location() == time.UTC && a.Title == b.Title
	}) {
		t.Errorf("PressReleases = %+v\nwant %+v", got, want)
	}
	api.wantRequest(t, 0, "/press_releases", url.Values{
		"symbol": {"MSFT"}, "start_date": {"2026-11-01T09:30:00"}, "timezone": {"UTC"},
		"outputsize": {"10"}, "page": {"2"}, "apikey": {testKey},
	})

	if _, err := c.PressReleases(t.Context(), "MSFT", at("2026-11-01T09:30:00Z"), 2, 10); err != nil {
		t.Fatal(err)
	}
	if n := api.count(); n != 2 {
		t.Errorf("%d requests, want 2: press releases are polled, so never cached", n)
	}
}

func TestFundamentalsRejectsBadEndpoint(t *testing.T) {
	api := &fakeAPI{replies: []reply{fixture(t, "earnings_aapl.json")}}
	c := newTestClient(t, 10, api)

	for _, endpoint := range []string{"../x", "earnings/../x", "earnings?symbol=MSFT", "Earnings", ""} {
		if _, err := c.Fundamentals(t.Context(), endpoint, "AAPL"); err == nil {
			t.Errorf("Fundamentals(%q) succeeded, want an error", endpoint)
		}
	}
	if n := api.count(); n != 0 {
		t.Errorf("%d requests, want none", n)
	}
}

func TestTimeoutErrorHidesKey(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		c := newTestClient(t, 10, http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			<-r.Context().Done() // never answers
		}))

		_, err := c.TimeSeries(t.Context(), "AAPL", "1day", 5)
		if err == nil {
			t.Fatal("want a timeout error")
		}
		if waited := time.Since(start); waited != 15*time.Second {
			t.Errorf("gave up after %v, want 15s", waited)
		}
		if strings.Contains(err.Error(), testKey) {
			t.Errorf("error shows the API key: %v", err)
		}
	})
}

// fakeAPI is a fake Twelve Data server. It answers each request with the next reply
// (the last one repeats), after delay, and records each request and the time it arrived.
type fakeAPI struct {
	replies []reply
	delay   time.Duration // before each reply, as a real call takes a few hundred milliseconds

	mu    sync.Mutex
	urls  []*url.URL
	times []time.Time
}

type reply struct {
	status int
	body   []byte
}

func (f *fakeAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	i := len(f.urls)
	f.urls = append(f.urls, r.URL)
	f.times = append(f.times, time.Now())
	f.mu.Unlock()

	time.Sleep(f.delay)
	rep := f.replies[min(i, len(f.replies)-1)]
	w.WriteHeader(rep.status)
	_, _ = w.Write(rep.body)
}

func (f *fakeAPI) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.urls)
}

// wantRequest checks the path and query of request i.
func (f *fakeAPI) wantRequest(t *testing.T, i int, path string, query url.Values) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if i >= len(f.urls) {
		t.Fatalf("got %d requests, want request %d", len(f.urls), i)
	}
	if u := f.urls[i]; u.Path != path || u.Query().Encode() != query.Encode() {
		t.Errorf("request %d = %s?%s\nwant %s?%s", i, u.Path, u.RawQuery, path, query.Encode())
	}
}

// wantTimes checks when the requests arrived (RFC 3339).
func (f *fakeAPI) wantTimes(t *testing.T, want ...string) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if !slices.EqualFunc(f.times, want, func(got time.Time, want string) bool { return got.Equal(at(want)) }) {
		t.Errorf("requests at %v, want %v", f.times, want)
	}
}

func fixture(t *testing.T, name string) reply {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return reply{http.StatusOK, body}
}

// newTestClient returns a Client with its own cache that talks to h over in-memory
// connections. The server then runs inside the synctest bubble, and the fake clock can
// move on while the client waits for a credit; a real socket would keep the bubble busy.
func newTestClient(t *testing.T, perMinute int, h http.Handler) *Client {
	t.Helper()
	return newTestClientWithCache(t, perMinute, h, NewCache())
}

// newTestClientWithCache is newTestClient with the given cache; nil means none.
func newTestClientWithCache(t *testing.T, perMinute int, h http.Handler, cache *Cache) *Client {
	t.Helper()
	ln := &pipeListener{conns: make(chan net.Conn), closed: make(chan struct{})}
	srv := &httptest.Server{Listener: ln, Config: &http.Server{Handler: h}}
	srv.Start()
	t.Cleanup(srv.Close)

	c := NewClient(srv.URL, testKey, NewLimiter(perMinute, nil), cache, slog.New(slog.DiscardHandler))
	c.http.Transport = &http.Transport{DialContext: ln.dial}
	t.Cleanup(c.http.CloseIdleConnections)
	return c
}

// pipeListener is an in-memory net.Listener; dial is its client side.
type pipeListener struct {
	conns     chan net.Conn
	closed    chan struct{}
	closeOnce sync.Once
}

func (l *pipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *pipeListener) Close() error {
	l.closeOnce.Do(func() { close(l.closed) })
	return nil
}

func (l *pipeListener) Addr() net.Addr { return pipeAddr{} }

func (l *pipeListener) dial(ctx context.Context, _, _ string) (net.Conn, error) {
	server, client := net.Pipe()
	select {
	case l.conns <- server:
		return client, nil
	case <-l.closed:
		return nil, net.ErrClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

type pipeAddr struct{}

func (pipeAddr) Network() string { return "pipe" }
func (pipeAddr) String() string  { return "pipe" }

// dailySeries is a /time_series reply for a symbol in UTC: today's open daily
// candle, then closed days before it, newest first. The candle that opened i
// days ago closed at 100+i. It reads the clock, so call it inside the bubble.
func dailySeries(closed int) reply {
	today := time.Now().UTC().Truncate(24 * time.Hour)
	rows := make([]string, closed+1)
	for i := range rows {
		rows[i] = fmt.Sprintf(`{"datetime":%q,"close":"%d"}`, today.AddDate(0, 0, -i).Format(time.DateOnly), 100+i)
	}
	return reply{http.StatusOK, []byte(`{"meta":{"symbol":"EUR/USD","interval":"1day"},"values":[` + strings.Join(rows, ",") + `],"status":"ok"}`)}
}

func sameCandle(a, b Candle) bool {
	return a.Start.Equal(b.Start) && a.Start.Location() == time.UTC && a.Date == b.Date && a.Close == b.Close
}

// sleepUntil moves the fake clock of the synctest bubble forward to an RFC 3339 time.
func sleepUntil(rfc3339 string) {
	time.Sleep(time.Until(at(rfc3339)))
}

// at parses an RFC 3339 time and panics on a typo.
func at(rfc3339 string) time.Time {
	t, err := time.Parse(time.RFC3339, rfc3339)
	if err != nil {
		panic(err)
	}
	return t
}

// Usage reads Twelve Data's own count of the key's credits in its current
// minute, and the plan's credits a minute.
func TestClientUsage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var path, key string
		c := newTestClient(t, 10, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			path, key = r.URL.Path, r.URL.Query().Get("apikey")
			_, _ = io.WriteString(w, `{"timestamp":"2026-12-13 10:00:14","current_usage":123,"plan_limit":610}`)
		}))
		used, limit, minute, err := c.Usage(t.Context())
		if err != nil || used != 123 || limit != 610 || !minute.Equal(time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)) {
			t.Fatalf("Usage = %d, %d, %v, %v; want 123, 610, 2026-12-13 10:00 UTC", used, limit, minute, err)
		}
		if path != "/api_usage" || key != testKey {
			t.Fatalf("request = %s with key %q, want /api_usage with the API key", path, key)
		}

		bad := newTestClient(t, 10, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, `{"code":401,"message":"**apikey** parameter is incorrect","status":"error"}`)
		}))
		if _, _, _, err := bad.Usage(t.Context()); err == nil || !strings.Contains(err.Error(), "apikey") {
			t.Fatalf("Usage on an error = %v, want the API's message", err)
		}
	})
}

// A cached client answers at once too: a price asked for with a deadline
// before the next credit fails with ErrNoCredits instead of waiting.
func TestPriceFailsFastWithNoCreditBeforeItsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sleepUntil("2000-01-01T00:00:10Z")
		api := &fakeAPI{replies: []reply{{http.StatusOK, []byte(`{"price":"1.5"}`)}}}
		c := newTestClient(t, 1, api)
		if _, _, err := c.Price(t.Context(), "AAPL"); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		if _, _, err := c.Price(ctx, "MSFT"); !errors.Is(err, ErrNoCredits) {
			t.Fatalf("Price = %v, want ErrNoCredits", err)
		}
		if now := time.Now(); !now.Equal(at("2000-01-01T00:00:10Z")) {
			t.Fatalf("Price returned at %v, want at once", now.UTC())
		}
		if n := api.count(); n != 1 {
			t.Fatalf("%d requests, want 1", n)
		}
	})
}
