package market

import (
	"bytes"
	"context"
	"errors"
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
				want := url.Values{"symbol": {tc.symbol}, "interval": {tc.interval}, "outputsize": {strconv.Itoa(tc.n + 2)}, "apikey": {testKey}}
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
			"symbol": {"BTC/USD"}, "interval": {"1h"}, "outputsize": {"4"}, "apikey": {testKey},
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
		time.Sleep(cacheTTL - time.Minute) // now Dec 13, but the cached Dec 12 candle was open when fetched
		if again := series(); !slices.EqualFunc(again, first, sameCandle) {
			t.Errorf("cached call got %v, want %v", again, first)
		}
		if n := api.count(); n != 1 {
			t.Fatalf("%d requests, want 1: the second call should come from the cache", n)
		}
		time.Sleep(time.Minute)
		series()
		if n := api.count(); n != 2 {
			t.Errorf("%d requests, want 2: the entry should expire after %v", n, cacheTTL)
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
// (the last one repeats) and records each request and the time it arrived.
type fakeAPI struct {
	replies []reply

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

// newTestClient returns a Client that talks to h over in-memory connections. The server
// then runs inside the synctest bubble, and the fake clock can move on while the client
// waits for a credit; a real socket would keep the bubble busy.
func newTestClient(t *testing.T, perMinute int, h http.Handler) *Client {
	t.Helper()
	ln := &pipeListener{conns: make(chan net.Conn), closed: make(chan struct{})}
	srv := &httptest.Server{Listener: ln, Config: &http.Server{Handler: h}}
	srv.Start()
	t.Cleanup(srv.Close)

	c := NewClient(srv.URL, testKey, NewLimiter(perMinute), slog.New(slog.DiscardHandler))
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
