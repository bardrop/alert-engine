package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"golang.org/x/sync/errgroup"

	"github.com/bardrop/alert-engine/app/engine"
	"github.com/bardrop/alert-engine/internal/web"
)

// The price walk. Every symbol starts at startPrice and every rule's level
// is within levelRange of it, so crosses happen often.
const (
	startPrice = 100.0
	levelRange = 0.5
	priceStep  = 0.05 // standard deviation of one tick's move
	pullBack   = 0.01 // each tick closes 1% of the gap to startPrice

	alertLimit = 100_000 // the largest page GET /users/{id}/alerts returns
)

// loadtestOpts are the loadtest flags.
type loadtestOpts struct {
	url, token                                   string
	users, rules, symbols, ticks, batch, senders int
	seed                                         uint64
}

func loadtestCmd() *cobra.Command {
	var o loadtestOpts
	c := &cobra.Command{
		Use:   "loadtest",
		Short: "Drive a running server with many users, rules and EVAL: symbols, then print latency and alert numbers",
		RunE: func(cmd *cobra.Command, _ []string) error {
			if o.token == "" {
				o.token = os.Getenv("EVAL_TOKEN") // read here, so --help never shows it
			}
			if err := o.check(); err != nil {
				return err
			}
			rep, err := runLoadtest(cmd.Context(), o, slog.Default())
			if err != nil {
				return err
			}
			_, err = io.WriteString(cmd.OutOrStdout(), rep.String())
			return err
		},
	}
	f := c.Flags()
	f.StringVar(&o.url, "url", "http://localhost:8080", "server base URL")
	f.StringVar(&o.token, "token", "", "bearer token for POST /eval/ticks (default $EVAL_TOKEN)")
	f.IntVar(&o.users, "users", 300, "users that own the rules")
	f.IntVar(&o.rules, "rules", 3000, "rules in total, spread evenly over the users")
	f.IntVar(&o.symbols, "symbols", 1000, "EVAL: symbols")
	f.IntVar(&o.ticks, "ticks", 100_000, "ticks in total")
	f.IntVar(&o.batch, "batch", 100, "ticks per request")
	f.IntVar(&o.senders, "senders", 8, "requests in parallel; each sender owns a share of the symbols")
	f.Uint64Var(&o.seed, "seed", 1, "random seed for the rules and the prices")
	return c
}

func (o loadtestOpts) check() error {
	switch {
	case o.token == "":
		return errors.New("no token: pass --token or set EVAL_TOKEN")
	case o.users < 1 || o.symbols < 1 || o.batch < 1 || o.senders < 1:
		return errors.New("--users, --symbols, --batch and --senders must be at least 1")
	case o.rules < 0 || o.ticks < 0:
		return errors.New("--rules and --ticks must not be negative")
	}
	return nil
}

// loadReport is what one run measured. Latencies are sorted.
type loadReport struct {
	users, rules, ticks  int
	rulesTook, ticksTook time.Duration
	postLat              []time.Duration // POST /eval/ticks round trips
	alerts, duplicates   int
	alertLat             []time.Duration // detected_at - triggered_at
}

// runLoadtest creates the rules, streams the ticks, then reads back every
// user's alerts.
func runLoadtest(ctx context.Context, o loadtestOpts, log *slog.Logger) (loadReport, error) {
	api := newAPIClient(o.url, o.token, o.senders)
	rep := loadReport{users: o.users}
	start := time.Now() // alerts detected from here on belong to this run

	rules := makeRules(rand.New(rand.NewPCG(o.seed, 0)), o.users, o.rules, o.symbols)
	log.Info("creating rules", "rules", len(rules), "users", o.users, "symbols", o.symbols)
	t0 := time.Now()
	if err := createRules(ctx, api, rules, o.senders); err != nil {
		return rep, err
	}
	rep.rules, rep.rulesTook = len(rules), time.Since(t0)

	log.Info("sending ticks", "ticks", o.ticks, "batch", o.batch, "senders", min(o.senders, o.symbols))
	t0 = time.Now()
	postLat, err := sendTicks(ctx, api, o)
	if err != nil {
		return rep, err
	}
	rep.ticks, rep.ticksTook, rep.postLat = o.ticks, time.Since(t0), postLat

	log.Info("reading alerts", "users", o.users)
	alerts, err := fetchAlerts(ctx, api, o.users, start)
	if err != nil {
		return rep, err
	}
	seen := make(map[string]bool, len(alerts))
	for _, a := range alerts {
		if seen[a.AlertID] {
			rep.duplicates++
		}
		seen[a.AlertID] = true
		triggered, err1 := web.ParseTime(a.TriggeredAt)
		detected, err2 := web.ParseTime(a.DetectedAt)
		if err := errors.Join(err1, err2); err != nil {
			return rep, fmt.Errorf("alert %s: %w", a.AlertID, err)
		}
		rep.alertLat = append(rep.alertLat, detected.Sub(triggered))
	}
	rep.alerts = len(alerts)
	slices.Sort(rep.postLat)
	slices.Sort(rep.alertLat)
	return rep, nil
}

// loadRule is the body of POST /users/{user}/rules, plus the user.
type loadRule struct {
	user      string
	Name      string   `json:"name"`
	Symbols   []string `json:"symbols"`
	Condition any      `json:"condition"`
}

// makeRules spreads n rules evenly over the users, each on 1 to 3 random
// symbols. Most rules are price crosses_above or crosses_below a level, some
// are gt or lt, and about 10% also need rsi(1min, 14) < 70.
func makeRules(rng *rand.Rand, users, n, symbols int) []loadRule {
	rules := make([]loadRule, n)
	for i := range rules {
		var syms []string
		for want := min(1+rng.IntN(3), symbols); len(syms) < want; {
			if s := symbolName(rng.IntN(symbols)); !slices.Contains(syms, s) {
				syms = append(syms, s)
			}
		}
		price := map[string]any{"price": map[string]any{}}
		level := map[string]any{"value": math.Round((startPrice+(2*rng.Float64()-1)*levelRange)*100) / 100}
		var cond any
		switch x := rng.IntN(10); {
		case x == 0:
			rsi := map[string]any{"indicator": map[string]any{"name": "rsi", "interval": "1min", "time_period": 14}}
			cond = map[string]any{"all": []any{
				compare(rsi, "lt", map[string]any{"value": 70}),
				compare(price, "crosses_above", level),
			}}
		case x <= 3:
			cond = compare(price, []string{"gt", "lt"}[rng.IntN(2)], level)
		default:
			cond = compare(price, []string{"crosses_above", "crosses_below"}[rng.IntN(2)], level)
		}
		rules[i] = loadRule{user: userID(i % users), Name: "load rule " + strconv.Itoa(i+1), Symbols: syms, Condition: cond}
	}
	return rules
}

func compare(left any, op string, right any) map[string]any {
	return map[string]any{"left": left, "op": op, "right": right}
}

func userID(i int) string     { return "load-u" + strconv.Itoa(i+1) }
func symbolName(i int) string { return engine.EvalPrefix + "S" + strconv.Itoa(i+1) }

// createRules posts the rules, a few at a time.
func createRules(ctx context.Context, api *apiClient, rules []loadRule, parallel int) error {
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(parallel)
	for _, r := range rules {
		g.Go(func() error {
			return api.do(ctx, http.MethodPost, "/users/"+r.user+"/rules", r, http.StatusCreated, nil)
		})
	}
	return g.Wait()
}

// sendTicks gives each sender its own symbols, so a symbol's ticks leave in
// time order from one place, and an equal share of the ticks. Each sender
// waits for a request's answer before it sends the next. It returns the
// latency of every request.
func sendTicks(ctx context.Context, api *apiClient, o loadtestOpts) ([]time.Duration, error) {
	senders := min(o.senders, o.symbols)
	lat := make([][]time.Duration, senders) // one slice per sender: no lock needed
	g, ctx := errgroup.WithContext(ctx)
	for k := range senders {
		src := newTickSource(o.seed, k, senders, o.symbols)
		n := o.ticks / senders
		if k < o.ticks%senders {
			n++
		}
		g.Go(func() error {
			for sent := 0; sent < n; {
				size := min(o.batch, n-sent)
				body := map[string][]evalTick{"ticks": src.next(size, time.Now())}
				var resp struct {
					Accepted int `json:"accepted"`
				}
				t0 := time.Now()
				if err := api.do(ctx, http.MethodPost, "/eval/ticks", body, http.StatusOK, &resp); err != nil {
					return err
				}
				lat[k] = append(lat[k], time.Since(t0))
				if resp.Accepted != size {
					return fmt.Errorf("POST /eval/ticks accepted %d of %d ticks", resp.Accepted, size)
				}
				sent += size
			}
			return nil
		})
	}
	err := g.Wait()
	return slices.Concat(lat...), err
}

type evalTick struct {
	Symbol    string  `json:"symbol"`
	Price     float64 `json:"price"`
	Timestamp string  `json:"timestamp"`
}

// tickSource makes one sender's ticks: a price walk that stays near
// startPrice, and timestamps that always move forward.
type tickSource struct {
	rng     *rand.Rand
	symbols []string
	prices  []float64
	last    []time.Time // each symbol's previous timestamp
	pos     int         // next symbol, round robin
}

// newTickSource returns sender k's source: symbols k, k+senders, k+2*senders...
func newTickSource(seed uint64, k, senders, symbols int) *tickSource {
	s := &tickSource{rng: rand.New(rand.NewPCG(seed, uint64(k)+1))}
	for i := k; i < symbols; i += senders {
		s.symbols = append(s.symbols, symbolName(i))
		s.prices = append(s.prices, startPrice)
	}
	s.last = make([]time.Time, len(s.symbols))
	return s
}

// next returns n ticks stamped now, taking the symbols in turn. A symbol's
// tick is always at least 1 ms after its previous one.
func (s *tickSource) next(n int, now time.Time) []evalTick {
	now = now.Truncate(time.Millisecond) // timestamps are sent with milliseconds
	ticks := make([]evalTick, n)
	for i := range ticks {
		j := s.pos
		s.pos = (s.pos + 1) % len(s.symbols)
		s.prices[j] += (startPrice-s.prices[j])*pullBack + s.rng.NormFloat64()*priceStep
		ts := now
		if !ts.After(s.last[j]) {
			ts = s.last[j].Add(time.Millisecond)
		}
		s.last[j] = ts
		ticks[i] = evalTick{Symbol: s.symbols[j], Price: s.prices[j], Timestamp: web.FormatTime(ts)}
	}
	return ticks
}

// alertRow is the part of an alert the report needs.
type alertRow struct {
	AlertID     string `json:"alert_id"`
	TriggeredAt string `json:"triggered_at"`
	DetectedAt  string `json:"detected_at"`
}

// fetchAlerts reads the alerts each user got since the run started.
func fetchAlerts(ctx context.Context, api *apiClient, users int, since time.Time) ([]alertRow, error) {
	query := url.Values{"since": {web.FormatTime(since)}, "limit": {strconv.Itoa(alertLimit)}}.Encode()
	var all []alertRow
	for u := range users {
		var resp struct {
			Alerts []alertRow `json:"alerts"`
		}
		if err := api.do(ctx, http.MethodGet, "/users/"+userID(u)+"/alerts?"+query, nil, http.StatusOK, &resp); err != nil {
			return nil, err
		}
		if len(resp.Alerts) == alertLimit {
			return nil, fmt.Errorf("user %s has a full page of %d alerts, so the count would be short; send fewer --ticks", userID(u), alertLimit)
		}
		all = append(all, resp.Alerts...)
	}
	return all, nil
}

// apiClient calls the alert engine's HTTP API.
type apiClient struct {
	base, token string
	http        *http.Client
}

func newAPIClient(base, token string, conns int) *apiClient {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = conns // the default of 2 would reopen connections under load
	return &apiClient{
		base:  strings.TrimRight(base, "/"),
		token: token,
		http:  &http.Client{Transport: tr, Timeout: time.Minute}, // a stuck server fails the run
	}
}

// do sends body (if not nil) as JSON and decodes the answer into out (if not
// nil). Any status but want is an error with the server's message.
func (c *apiClient) do(ctx context.Context, method, path string, body any, want int, out any) error {
	var reqBody io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reqBody = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, reqBody)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.token)
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body) // read to the end, so the connection is reused
	if err != nil {
		return err
	}
	if resp.StatusCode != want {
		return fmt.Errorf("%s %s: %d %s", method, path, resp.StatusCode, bytes.TrimSpace(raw))
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(raw, out)
}

func (r loadReport) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "rules created:       %d for %d users in %s (%.0f rules/s)\n",
		r.rules, r.users, round(r.rulesTook), perSecond(r.rules, r.rulesTook))
	fmt.Fprintf(&b, "ticks sent:          %d in %d requests in %s (%.0f ticks/s)\n",
		r.ticks, len(r.postLat), round(r.ticksTook), perSecond(r.ticks, r.ticksTook))
	fmt.Fprintf(&b, "POST /eval/ticks:    p50 %s  p95 %s  p99 %s  max %s\n",
		round(percentile(r.postLat, 50)), round(percentile(r.postLat, 95)),
		round(percentile(r.postLat, 99)), round(percentile(r.postLat, 100)))
	fmt.Fprintf(&b, "alerts fired:        %d\n", r.alerts)
	fmt.Fprintf(&b, "alert latency:       p50 %s  p99 %s  max %s  (detected_at - triggered_at)\n",
		round(percentile(r.alertLat, 50)), round(percentile(r.alertLat, 99)), round(percentile(r.alertLat, 100)))
	fmt.Fprintf(&b, "duplicate alert_ids: %d\n", r.duplicates)
	return b.String()
}

// percentile returns the p-th percentile of sorted values (nearest rank), or
// 0 for none.
func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	i := int(math.Ceil(p/100*float64(len(sorted)))) - 1
	return sorted[max(0, min(i, len(sorted)-1))]
}

func perSecond(n int, d time.Duration) float64 {
	if d <= 0 {
		return 0
	}
	return float64(n) / d.Seconds()
}

func round(d time.Duration) time.Duration { return d.Round(100 * time.Microsecond) }
