// Package market gets market data from Twelve Data.
package market

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata" // exchange time zones, even in a minimal container
)

const (
	defaultBaseURL = "https://api.twelvedata.com"
	maxRetries     = 2 // retries after a 429
)

// apiName matches an endpoint name such as "rsi", "t3ma" or "income_statement",
// so a name that comes from a rule can't change the request path.
var apiName = regexp.MustCompile(`^[a-z0-9_]+$`)

// Candle is one closed candle.
type Candle struct {
	Start time.Time // candle open time, UTC
	Date  string    // "YYYY-MM-DD" in the exchange time zone (useful for 1day)
	Close float64
}

// Point is one closed point of an indicator.
type Point struct {
	Datetime string             // as the API returns it ("2026-12-11" or "2026-12-12 08:50:00")
	Values   map[string]float64 // every numeric output, e.g. {"macd":..,"macd_signal":..,"macd_hist":..}
	First    string             // the line the API sent first, which a rule without "output" reads
}

// APIError is an error reported by Twelve Data, such as code 400 "**symbol** not found".
type APIError struct {
	Code    int
	Message string
}

func (e *APIError) Error() string { return e.Message }

// Rejected reports whether err is Twelve Data refusing the request itself: an
// *APIError with a 4xx code other than 429, such as an unknown symbol. Asking
// again soon gets the same answer. A 429, a 5xx or a network error may pass
// on a retry.
func Rejected(err error) bool {
	apiErr, ok := errors.AsType[*APIError](err)
	return ok && apiErr.Code >= 400 && apiErr.Code < 500 && apiErr.Code != http.StatusTooManyRequests
}

// Client calls the Twelve Data REST API. It is safe for concurrent use.
// Every request spends a credit from the Limiter. With a Cache, a successful
// response is reused for CacheTTL, and a request in flight is shared.
type Client struct {
	baseURL string
	apiKey  string
	lim     *Limiter
	cache   *Cache // nil: every call asks the API
	log     *slog.Logger
	http    *http.Client
}

// NewClient returns a Client. baseURL "" means https://api.twelvedata.com.
// Clients given one cache share its responses and its requests in flight,
// while each spends credits from its own lim. With a nil cache, every call
// asks the API.
func NewClient(baseURL, apiKey string, lim *Limiter, cache *Cache, log *slog.Logger) *Client {
	return &Client{
		baseURL: strings.TrimSuffix(cmp.Or(baseURL, defaultBaseURL), "/"),
		apiKey:  apiKey,
		lim:     lim,
		cache:   cache,
		log:     log,
		http:    &http.Client{Timeout: 15 * time.Second},
	}
}

// TimeSeries returns the last n closed candles, oldest first (fewer if the API has less history).
func (c *Client) TimeSeries(ctx context.Context, symbol, interval string, n int) ([]Candle, error) {
	const path = "/time_series"
	rows, err := c.series(ctx, path, symbol, interval, nil, n)
	if err != nil {
		return nil, err
	}
	candles := make([]Candle, len(rows))
	for i, r := range rows {
		price, ok := number(r.fields["close"])
		if !ok {
			return nil, wrap(path, symbol, fmt.Errorf("%s: bad close %v", r.datetime, r.fields["close"]))
		}
		candles[i] = Candle{Start: r.start.UTC(), Date: r.start.Format(time.DateOnly), Close: price}
	}
	return candles, nil
}

// Indicator returns the last n closed points of indicator name (its endpoint, e.g. "rsi"), oldest first.
// params, such as {"time_period": "14"}, are passed through as query params.
func (c *Client) Indicator(ctx context.Context, symbol, name, interval string, params map[string]string, n int) ([]Point, error) {
	if !apiName.MatchString(name) {
		return nil, fmt.Errorf("twelvedata: bad indicator name %q", name)
	}
	rows, err := c.series(ctx, "/"+name, symbol, interval, params, n)
	if err != nil {
		return nil, err
	}
	points := make([]Point, len(rows))
	for i, r := range rows {
		values := make(map[string]float64, len(r.fields))
		for k, v := range r.fields {
			if f, ok := number(v); ok && k != "datetime" {
				values[k] = f
			}
		}
		points[i] = Point{Datetime: r.datetime, Values: values, First: r.first}
	}
	return points, nil
}

// Fundamentals returns the decoded JSON of GET /{endpoint}?symbol=.., e.g. endpoint "statistics" or "earnings".
func (c *Client) Fundamentals(ctx context.Context, endpoint, symbol string) (any, error) {
	if !apiName.MatchString(endpoint) {
		return nil, fmt.Errorf("twelvedata: bad endpoint %q", endpoint)
	}
	path := "/" + endpoint
	body, _, err := c.get(ctx, path, url.Values{"symbol": {symbol}})
	if err != nil {
		return nil, err
	}
	var v any
	if err := json.Unmarshal(body, &v); err != nil {
		return nil, wrap(path, symbol, fmt.Errorf("decode response: %w", err))
	}
	return v, nil
}

// Price returns the latest price of symbol and when it was asked for: GET /price.
// A cached answer keeps its original time.
func (c *Client) Price(ctx context.Context, symbol string) (float64, time.Time, error) {
	const path = "/price"
	body, sent, err := c.get(ctx, path, url.Values{"symbol": {symbol}})
	if err != nil {
		return 0, time.Time{}, err
	}
	var resp struct {
		Price any `json:"price"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return 0, time.Time{}, wrap(path, symbol, fmt.Errorf("decode response: %w", err))
	}
	price, ok := number(resp.Price)
	if !ok {
		return 0, time.Time{}, wrap(path, symbol, fmt.Errorf("bad price %v", resp.Price))
	}
	return price, sent, nil
}

// Release is one press release.
type Release struct {
	ID    string
	Time  time.Time // when it was released, UTC
	Title string
}

// startDate is the layout of the start_date query param.
const startDate = "2006-01-02T15:04:05"

// PressReleases returns page (from 1) of up to n press releases of symbol
// released at or after since, newest first: GET /press_releases. It is never
// cached, because callers poll it for new releases. An item without an ID or
// a readable time is skipped.
func (c *Client) PressReleases(ctx context.Context, symbol string, since time.Time, page, n int) ([]Release, error) {
	const path = "/press_releases"
	body, _, err := c.request(ctx, ctx, path, url.Values{
		"symbol":     {symbol},
		"start_date": {since.UTC().Format(startDate)},
		"timezone":   {"UTC"},
		"outputsize": {strconv.Itoa(n)},
		"page":       {strconv.Itoa(page)},
	})
	if err != nil {
		return nil, err
	}
	var resp struct {
		Items []struct {
			ID       string `json:"id"`
			Datetime string `json:"datetime"`
			Title    string `json:"title"`
		} `json:"press_releases"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, wrap(path, symbol, fmt.Errorf("decode response: %w", err))
	}
	releases := make([]Release, 0, len(resp.Items))
	for _, it := range resp.Items {
		t, err := time.Parse(time.RFC3339, it.Datetime)
		if it.ID == "" || err != nil {
			c.log.Warn("twelvedata: press release skipped", "symbol", symbol, "id", it.ID, "datetime", it.Datetime)
			continue
		}
		releases = append(releases, Release{ID: it.ID, Time: t.UTC(), Title: it.Title})
	}
	return releases, nil
}

// row is one row of a time series or indicator response.
type row struct {
	datetime string         // as the API sent it
	start    time.Time      // candle open time, in the exchange time zone
	fields   map[string]any // the whole row; numbers mostly arrive as strings ("47503.33")
	first    string         // the first key after "datetime", in the API's order
}

// sizes are the history lengths series asks for: n is rounded up to the first
// that covers it, so nearby lengths share one request and one cached response.
// 31 is what the daily worker fetches per symbol, so a backtest of up to 30
// days reuses it.
var sizes = [...]int{31, 101, 1001}

// size returns how many closed rows series asks for when n are wanted.
func size(n int) int {
	for _, s := range sizes {
		if n <= s {
			return s
		}
	}
	return n
}

// series returns the last n closed rows of a time series or indicator, oldest first.
func (c *Client) series(ctx context.Context, path, symbol, interval string, params map[string]string, n int) ([]row, error) {
	sp, ok := spans[interval]
	if !ok {
		return nil, wrap(path, symbol, fmt.Errorf("unsupported interval %q", interval))
	}
	if n < 1 {
		return nil, wrap(path, symbol, fmt.Errorf("n must be positive, got %d", n))
	}
	q := url.Values{}
	for k, v := range params {
		q.Set(k, v)
	}
	q.Set("symbol", symbol)
	q.Set("interval", interval)
	q.Set("outputsize", strconv.Itoa(size(n)+2)) // one more for the open candle, one spare
	body, sent, err := c.get(ctx, path, q)
	if err != nil {
		return nil, err
	}
	rows, err := closedRows(body, sp, sent, n)
	if err != nil {
		return nil, wrap(path, symbol, err)
	}
	return rows, nil
}

// span is how long one candle lasts.
type span struct {
	d            time.Duration // intraday intervals
	days, months int           // calendar intervals, counted in the exchange time zone
}

// end returns the time a candle that opened at start closes.
func (s span) end(start time.Time) time.Time {
	return start.Add(s.d).AddDate(0, s.months, s.days)
}

// spans holds the supported intervals.
var spans = map[string]span{
	"1min":   {d: time.Minute},
	"5min":   {d: 5 * time.Minute},
	"15min":  {d: 15 * time.Minute},
	"30min":  {d: 30 * time.Minute},
	"45min":  {d: 45 * time.Minute},
	"1h":     {d: time.Hour},
	"2h":     {d: 2 * time.Hour},
	"4h":     {d: 4 * time.Hour},
	"1day":   {days: 1},
	"1week":  {days: 7},
	"1month": {months: 1},
}

// closedRows decodes a time series or indicator response and returns the last n rows whose
// candle had closed at time now, oldest first. The API sends rows newest first, and the
// newest one is usually still open.
func closedRows(body []byte, sp span, now time.Time, n int) ([]row, error) {
	var resp struct {
		Meta struct {
			ExchangeTimezone string `json:"exchange_timezone"`
		} `json:"meta"`
		Values []json.RawMessage `json:"values"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("decode response: %w", err)
	}
	loc := time.UTC // crypto and forex have no exchange time zone
	if tz := resp.Meta.ExchangeTimezone; tz != "" {
		l, err := time.LoadLocation(tz)
		if err != nil {
			return nil, err
		}
		loc = l
	}
	rows := make([]row, 0, min(n, len(resp.Values)))
	first := ""
	if len(resp.Values) > 0 {
		first = firstLine(resp.Values[0]) // every row lists its lines in the same order
	}
	for _, raw := range resp.Values {
		var fields map[string]any
		if err := json.Unmarshal(raw, &fields); err != nil {
			return nil, fmt.Errorf("decode response: %w", err)
		}
		dt, _ := fields["datetime"].(string)
		start, err := parseDatetime(dt, loc)
		if err != nil {
			return nil, err
		}
		if sp.end(start).After(now) {
			continue // still open
		}
		rows = append(rows, row{datetime: dt, start: start, fields: fields, first: first})
		if len(rows) == n {
			break
		}
	}
	slices.Reverse(rows)
	return rows, nil
}

// firstLine returns the first key after "datetime" in one row of values: the
// indicator's first line. A map loses the order, so it reads the tokens.
func firstLine(raw json.RawMessage) string {
	dec := json.NewDecoder(bytes.NewReader(raw))
	if t, err := dec.Token(); err != nil || t != json.Delim('{') {
		return ""
	}
	for dec.More() {
		t, err := dec.Token()
		if err != nil {
			return ""
		}
		if key, _ := t.(string); key != "datetime" {
			return key
		}
		var skip json.RawMessage
		if err := dec.Decode(&skip); err != nil {
			return ""
		}
	}
	return ""
}

// parseDatetime parses "2006-01-02 15:04:05" (intraday) or "2006-01-02" (1day and longer) in loc.
func parseDatetime(s string, loc *time.Location) (time.Time, error) {
	layout := time.DateTime
	if len(s) == len(time.DateOnly) {
		layout = time.DateOnly
	}
	return time.ParseInLocation(layout, s, loc)
}

// number reads a JSON number that may arrive as a string ("47503.33").
func number(v any) (float64, bool) {
	switch v := v.(type) {
	case float64:
		return v, true
	case string:
		f, err := strconv.ParseFloat(v, 64)
		return f, err == nil
	}
	return 0, false
}

// get returns the body of a successful GET path?q and the time its request was sent.
// A fresh cached response costs nothing, and callers that ask at the same time
// share one request. A caller that leaves fails only itself. The request waits
// for a credit only while someone waits for it; once the credit is spent, it
// finishes and fills the cache even if all have left.
func (c *Client) get(ctx context.Context, path string, q url.Values) ([]byte, time.Time, error) {
	if c.cache == nil {
		return c.request(ctx, ctx, path, q)
	}
	if err := ctx.Err(); err != nil { // a caller that has left starts no request
		return nil, time.Time{}, wrap(path, q.Get("symbol"), err)
	}
	key := path + "?" + q.Encode() // no API key: safe to log
	e, f, isNew := c.cache.join(key)
	if f == nil {
		return e.body, e.sent, nil
	}
	if isNew {
		// The flight waits for a credit as long as a caller waits for it, so
		// a caller that cannot wait for the next one ends it at once.
		if err := c.lim.Ready(ctx); err != nil {
			err = wrap(path, q.Get("symbol"), err)
			c.cache.land(key, f, entry{}, err)
			return nil, time.Time{}, err
		}
		go func() {
			body, sent, err := c.request(f.ctx, context.WithoutCancel(f.ctx), path, q)
			c.cache.land(key, f, entry{body: body, sent: sent}, err)
		}()
	}
	select {
	case <-f.done:
		if f.err != nil {
			return nil, time.Time{}, f.err
		}
		return f.e.body, f.e.sent, nil
	case <-ctx.Done():
		c.cache.leave(f)
		return nil, time.Time{}, wrap(path, q.Get("symbol"), ctx.Err())
	}
}

// Usage asks Twelve Data for the key's credits used in its current minute,
// ours included, and the plan's credits a minute (/api_usage, 1 credit).
func (c *Client) Usage(ctx context.Context) (used, limit int, minute time.Time, err error) {
	body, _, err := c.request(ctx, ctx, "/api_usage", url.Values{})
	if err != nil {
		return 0, 0, time.Time{}, err
	}
	var r struct {
		Timestamp string `json:"timestamp"`
		Used      int    `json:"current_usage"`
		Limit     int    `json:"plan_limit"`
	}
	if err := json.Unmarshal(body, &r); err != nil {
		return 0, 0, time.Time{}, fmt.Errorf("twelvedata: /api_usage: %w", err)
	}
	at, err := time.Parse(time.DateTime, r.Timestamp)
	if err != nil {
		return 0, 0, time.Time{}, fmt.Errorf("twelvedata: /api_usage: timestamp %q: %w", r.Timestamp, err)
	}
	return r.Used, r.Limit, at.Truncate(time.Minute), nil
}

// request sends GET path?q, past the cache, and returns the body of a successful
// response and the time the request was sent. Each request spends a credit, waited
// for under ctx; once it is spent, the request runs under sendCtx. After a 429 it
// marks the minute spent and retries, so Take waits for the next minute.
func (c *Client) request(ctx, sendCtx context.Context, path string, q url.Values) ([]byte, time.Time, error) {
	key := path + "?" + q.Encode() // no API key: safe to log
	symbol := q.Get("symbol")
	for attempt := 1; ; attempt++ {
		if err := c.lim.Take(ctx); err != nil {
			return nil, time.Time{}, wrap(path, symbol, err)
		}
		sent := time.Now() // before the request: a candle that closes during it may come back unfinished
		body, err := c.fetch(sendCtx, key)
		if apiErr, ok := errors.AsType[*APIError](err); ok && apiErr.Code == http.StatusTooManyRequests {
			c.log.Warn("twelvedata: out of credits for this minute", "request", key, "attempt", attempt)
			c.lim.Spent()
			if attempt <= maxRetries {
				continue
			}
		}
		if err != nil {
			return nil, time.Time{}, wrap(path, symbol, err)
		}
		return body, sent, nil
	}
}

// fetch sends one GET request and returns the body of a successful response.
func (c *Client) fetch(ctx context.Context, key string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+key, nil)
	if err != nil {
		return nil, err
	}
	req.URL.RawQuery += "&apikey=" + url.QueryEscape(c.apiKey)
	resp, err := c.http.Do(req)
	if err != nil {
		if uerr, ok := errors.AsType[*url.Error](err); ok {
			return nil, uerr.Err // drop the URL: it holds the API key
		}
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	c.log.Debug("twelvedata: response", "request", key, "status", resp.StatusCode, "credits_left", resp.Header.Get("Api-Credits-Left"))
	if err := responseError(resp, body); err != nil {
		return nil, err
	}
	return body, nil
}

// responseError returns the error a response reports, or nil. Twelve Data reports most errors
// with HTTP 200 and a body like {"status":"error","code":400,"message":"..."}.
func responseError(resp *http.Response, body []byte) error {
	var r struct {
		Status  string `json:"status"`
		Code    int    `json:"code"`
		Message string `json:"message"`
	}
	_ = json.Unmarshal(body, &r) // a body of another shape fails later, in the caller's decoding
	if resp.StatusCode == http.StatusOK && r.Status != "error" {
		return nil
	}
	code := resp.StatusCode
	if code == http.StatusOK {
		code = r.Code
	}
	return &APIError{Code: code, Message: cmp.Or(r.Message, resp.Status)}
}

// wrap names the request in err: "twelvedata: /rsi EUR/USD: **symbol** not found".
func wrap(path, symbol string, err error) error {
	return fmt.Errorf("twelvedata: %s %s: %w", path, symbol, err)
}
