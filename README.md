# Alert engine

Traders set rules on the live market. The engine checks them on every tick (stream rules), on every closed daily candle (daily rules), or on each new press release (news rules), and stores each firing exactly once, also across `kill -9`.

- **Live:** https://bardrop-alert-engine.fly.dev. The UI is at `/`, the API docs (Swagger UI, with "Try it out") at [`/docs`](https://bardrop-alert-engine.fly.dev/docs), and the raw API description at [`/openapi.json`](https://bardrop-alert-engine.fly.dev/openapi.json).
- **Design:** [docs/DESIGN.md](docs/DESIGN.md) has the decisions and the reasons behind them.

## Run it

Go 1.26+. No CGO: SQLite is the pure-Go `modernc.org/sqlite`.

```sh
export TWELVEDATA_API_KEY=...   # REST + WebSocket key
go run . serve                  # or `make run`, which reads .env
```

| Env | Default | Meaning |
| --- | --- | --- |
| `PORT` | `8080` | HTTP port |
| `DB_PATH` | `data/engine.db` | SQLite file (WAL) |
| `TWELVEDATA_API_KEY` | none | without it: no live feed, no daily or news data; `/eval/ticks` still works |
| `TWELVEDATA_REST_URL` | `https://api.twelvedata.com` | REST base URL, for a simulator |
| `TWELVEDATA_WS_URL` | `wss://ws.twelvedata.com/v1/quotes/price` | price stream URL, for a simulator |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error`; a line per request is `debug` |

```sh
make test     # go test -race ./...
make lint     # gofmt + golangci-lint (default settings)
go run . loadtest --url http://localhost:8080   # level 5 numbers
python3 evals/run_evals.py --url http://localhost:8080                 # public evals (task repo)
fly deploy    # one machine, a volume at /data, restart policy "always"
```

## Levels

| Level | Status | How |
| --- | --- | --- |
| 1 Daily data | done | `backtest` replays closed daily candles; indicators come from their API endpoints with the rule's params; `all`/`any` to any depth. |
| 2 Stream | done | One WebSocket for all symbols. Price rules fire once per crossing. |
| 3 Restart | done | Alerts and rule state commit in one SQLite transaction. After `kill -9` the machine is back in about 1 s and resubscribes at once. |
| 4 Stream indicators | done | Candles built from ticks; `sma ema rsi macd bbands roc` updated in O(1) per candle; warm-up from `/time_series`. A live check matched the API to 5 decimals (BTC/USD 1min rsi, macd, bbands). |
| 5 Stream at scale | done | A tick touches only its own symbol's rules. Numbers below. |
| 6 Fundamentals | done | `{"field": "<endpoint>.<path>"}` over 22 endpoints; a missing path makes the comparison false. |
| 7 Daily under load | done | A worker fetches each symbol once for all its rules, and again only when a new daily candle may have closed. Its own credit budget. |
| 8 News and earnings | done | `{"news": {}}` fires once for each new press release of the rule's symbols (below). Earnings through `field` (`earnings.earnings.0.surprise_prc`). |
| 9 UI | done | `/`: your alerts with live prices and what keeps each one from working, the fired log, a create panel with symbol search, a guided builder and a JSON tab, opt-in desktop notifications. New firings show "New" until you look: 2 s with the tab in front, or at once when the pointer is over the list; a background tab keeps them New and counts them in its title. |

Public evals against the live URL: validation 8/8, crud 5/5, stream 9/9, restart 3/3, daily 13/13, fundamentals 3/3.

## How rules are found for a tick

- **One owner.** A single goroutine (the engine loop) owns all rule and market state. No locks on the hot path.
- **One door.** WebSocket ticks, `/eval/ticks`, and rule changes all reach the loop as events on one bounded channel. `/eval/ticks` goes through the same code as live ticks.
- **Index by symbol.** The engine keeps `symbol → its candles, indicators and rule slots`. A tick does one map lookup, updates that symbol's candles, and steps only that symbol's rules. Its cost does not depend on how many rules other symbols have.
- **Shared indicators.** One indicator instance per (symbol, interval, name, params) serves every rule that reads it.
- **Batches.** The loop takes one event, drains up to 1,000 more that are waiting, applies them in order, and commits once. Quiet: one tick per commit, low latency. Busy: one commit per thousand ticks.
- **Daily and news rules** are not on the tick path. The daily worker and the news worker each group their rules by symbol.

## How duplicate alerts are prevented

- **Fire on the change.** Each (rule, symbol) keeps its state: the last result, the previous values a cross compares against, and a fire count. A rule fires when its condition goes from false to true.
- **Fixed IDs.** `alert_id` is `<rule_id>:<symbol>:<fire_count>` on the stream, `<rule_id>:<symbol>:<candle date>` for daily rules and `<rule_id>:<symbol>:news:<release id>` for news rules. It is the table's primary key, so a firing cannot be stored twice.
- **Stored IDs.** The daily and news workers skip an `alert_id` that is already stored, so a repeat is a no-op. The stream loop treats one as an error and fails stop, as it would mean its state and alerts went out of step.
- **One transaction.** Alerts are written in the same SQLite transaction as the state that produced them (WAL, `synchronous=FULL`). After a crash, either both are on disk or neither is.
- **Fail-stop.** If a commit fails, the process exits and restarts from the last commit, so memory never runs ahead of disk.
- **Acknowledge after commit.** `/eval/ticks` replies only after its ticks and alerts are stored. A request is all or nothing. The endpoint is public, as the task asks.
- **Deleted rules stay silent.** The stream loop removes a rule in order with ticks. The daily and news workers check inside their transaction that the rule still exists.

## Stream ticks and candles

These follow the organizers' answers in Slack.

- **Two times per live tick.** The WebSocket timestamp is the minute the price belongs to, so it picks the candle. The price happened when it arrived, so the arrival is `triggered_at`, and latency is `detected_at − triggered_at`. An `/eval/ticks` tick has one time, used for both.
- **Late prices correct the past.** A price for an older minute than the symbol's newest is a correction:
  - It becomes the close of that minute's closed candle, or fills a gap, unless a later minute of that candle already set the close.
  - The indicators are rebuilt on the corrected history, and the candle is saved again.
  - It is not the current price. If it changed a closed candle, the symbol's rules are checked again at once, with the correction's arrival as `triggered_at`. A level that now holds fires. A cross does not: a correction changes the past, it is not a new crossing.
- **A candle closes on the first tick of the next interval.** An interval with no ticks makes no candle, for live and `EVAL:` symbols alike. Twelve Data's `/time_series` does the same: it skips minutes with no trades (BRK.A 1min on 2026-12-11 has 23 such gaps).
- **Crosses happen on the closing tick.** An indicator changes only when a candle closes. So `crosses_above` or `crosses_below` on an indicator is true only on the tick that closes the candle where it crossed, and false on the next ticks. Inside `all`, every other part must hold on that same tick.
- **Warm-up.** A live (symbol, interval) with indicator rules gets its closed candles from `/time_series` once per process, and again only if a new rule needs more.
  - It asks for as many candles as its indicators need to be ready (see "Memory" below): 56 for EMA 9, 206 for MACD 12/26/9, at most 1,599 (MACD at the largest periods).
  - A failed fetch is tried again after 30 s, with the wait doubling up to 10 min, 8 tries at most. A refused one (such as an unknown symbol) is not tried again.
  - If the API's candles cover the bucket of the open candle saved before a restart, that candle is stale and is dropped.
  - A live indicator gives no value until its series holds all it needs: from its warm-up, or from that many live candles. So a rule that adds RSI to a series that holds only 33 candles for BBands waits for its own warm-up instead of reading a young seed. If the API has fewer candles than asked, those are all there is, and they count.
  - The REST API is often 1–5 min behind the price feed. So a warm-up can end minutes before the first live candle, with candles missing between. Every missing minute counts, so a late price that fills one does not hide the others. Until they are all there, the indicator gives no value, and the warm-up is fetched again every 30 s for up to 7.5 min (at most 15 credits), so a value comes at most 30 s after the API catches up. A refill asks for what the series needs when it goes out. It is skipped if the hole closed meanwhile, or while another warm-up of the series is on its way (say, a new rule's, waiting for a credit): that one brings the API's newest candles, and its landing checks the hole again. And a refill never asks less than 30 s after the series last got candles: if another warm-up landed meanwhile, it waits the rest of the 30 s. If the API still has no candles there, they go on the rule as a problem and the indicator reads across the hole. It is no hole if the API already has the first live minute (it makes no candle for a minute with no trades), or if the API's newest candle is over 10 min old at the fetch (a quiet symbol or a closed market).
  - Once an indicator gives a value, it keeps giving them, also after a restart, so a true rule never fires twice because a value went and came back. The engine saves which indicators give values, and a restart restores exactly those. A hole left by the downtime is still filled. Any other indicator on candles loaded from disk waits for the boot warm-up, as a hole may have been open at the kill.
  - A warm-up never fires. It only sets the values the next tick compares against, so a cross needs a real crossing after it.
  - `EVAL:` symbols get no warm-up: until an indicator has enough candles, every comparison with it is false.
- **Restart.** Each commit saves what changed: the closed candles (as many per symbol and interval as its indicators need), the open candles, each symbol's last price and newest minute, and which indicators give values. So those are ready again at once. When the window slides, the running indicators are rebuilt on it, so they read the same as after a restart.

## How credits are spent

The plan gives 610 credits a minute. Each user of the API has its own limiter, so none can starve another, and 10 stay spare. The budgets are named constants at the top of `cmd/serve.go`.

No answer is paid for twice. All budgets but the warm-ups share one cache:
- A reply is reused for 10 minutes, whichever budget fetched it. A backtest reuses what the daily worker fetched.
- A request still in flight is shared. If 50 users backtest the same rule at once, they pay once. A caller that leaves does not fail the others.
- A request spends its credit only while someone waits for it. If all callers leave before that, it stops, so asking and leaving at once cannot drain a budget. Once the credit is spent, the reply is cached even if all have left.
- No credit goes on data no rule needs. A warm-up, daily check or news poll whose symbol lost its last rule is skipped, and one already waiting for a credit stops at once. So after a mass delete the live users' fetches are not stuck behind dead work.
- History lengths are rounded up to 31, 101 or 1,001 rows, so nearby lengths share one reply. The daily worker fetches 31, so a backtest of up to 30 days costs nothing while its data is fresh.
- Warm-ups skip the cache: each one is read once, and at up to ~200 KB each they would only push out replies that get reused.
- The cache holds at most 64 MB. Past that, expired replies go first, then the oldest.
- Press releases are never cached: news must stay fresh.

| Budget | A minute | Spends on |
| --- | --- | --- |
| Stream warm-ups | 140 | One `/time_series` call per live (symbol, interval) that has indicator rules, for the candles they need (at most 1,599), once per process and again only when a new rule needs more; at most 4 at once; at most 8 tries if it fails. Ticks come over the WebSocket and spend no REST credits. `EVAL:` symbols never call the API. |
| Daily worker | 140 | Per symbol: 1 `time_series` + 1 per distinct indicator + 1 per fundamentals endpoint, shared by all rules on the symbol. Fetched again only when a new daily candle may have closed (the next exchange midnight + 75 min: an hour for a daylight saving shift, plus 10 min so a cached reply is never from before the close), when the data is 24 h old (fundamentals are never older than a day), or when a new rule reads something not held yet. A thousand users with rules on AAPL cost the same as one. |
| News worker | 140 | One `/press_releases` call per symbol about once a minute, shared by all news rules on it (more pages only when a page is full). With more than 140 symbols the interval grows: 1,000 symbols are asked about every 7 minutes. |
| Backtests | 140 | At most `symbols × (1 + indicators + endpoints)` per request, and at most 100 (else `400` with the count). Anything already in the shared cache or in flight is free. |
| Prices on the page | 40 | `GET /quotes`: a live tick younger than 10 minutes is free; otherwise one `/price` call, cached 10 minutes. A symbol the API does not know is not asked again for 10 minutes. When the minute's credits are spent, it answers at once with that reason instead of waiting. `EVAL:` symbols never call the API: only their last tick counts. |

On `429` the client marks the minute as spent for every budget, because the credits belong to the whole key, and waits for the next minute before it retries (at most twice). It never retries right away. At start, Twelve Data's own count of the current minute (`/api_usage`, 1 credit) is set on the key, and the key stops at 600, the budgets' sum, so a restart does not run into `429`s and other callers of the key keep 10. A backtest whose budget is spent may use what the daily and news budgets left that minute.

## Level 5: load numbers

`go run . loadtest --users 300 --rules 3000 --symbols 1000 --ticks 100000` against a local server on a laptop (no API key, 8 senders, 100 ticks per request):

| Measure | Result |
| --- | --- |
| Rules | 3,000 for 300 users, created in 0.2 s |
| Ticks | 100,000 in 1.74 s: 57,498 ticks/s |
| `POST /eval/ticks` latency (includes the SQLite commit) | p50 13.5 ms, p99 19.8 ms, max 22.9 ms |
| Alerts | 11,134, and 0 duplicate `alert_id`s |
| Alert latency (`detected_at − triggered_at`) | p50 1 ms, p99 4 ms, max 6 ms |
| Memory (RSS) | 15.8 MB empty, 33.5 MB with the rules, 44.7 MB after the run |

Two more runs of 1,000,000 ticks each on the same server added only 0.9 MB and then 0.45 MB (p99 23.9 ms and 27.4 ms, 0 duplicates).

### Memory

Memory is bounded by design:
- A live (symbol, interval) keeps only the closed candles its indicators need to be ready: the window for SMA, BBands and ROC; for EMA, RSI and MACD, enough candles after the seed that its weight is under 1e-4. At most 1,599. A candle takes 24 bytes.
- An `EVAL:` symbol keeps up to 1,599 closed candles of each of the 8 stream intervals, so a rule added later can replay them.
- A symbol leaves memory and the database when its last rule goes. An `EVAL:` symbol with no rule leaves after a minute with no tick. Only its last tick time stays (about 100 bytes), so an older tick is still refused.
- After big drops, memory goes back to the OS and free pages back to the disk, at most once a minute.
- One indicator instance per (symbol, interval, name, params), a bounded event channel, and a REST cache of at most 64 MB.
- At start, only the symbols that rules read are loaded. Candles are saved 64 to a row, so few rows are read.

A memory test on a laptop: `EVAL:` symbols, each with one RSI rule on 1min and 1,650 minutes of ticks, so each 1min series is full. Then every rule is deleted, then `kill -9` and a restart.

| Step | Before these changes | Now |
| --- | --- | --- |
| 1,000 symbols | RSS 343 MB, database 220 MB | RSS 188 MB, database 103 MB |
| 2,000 symbols | RSS 724 MB, database 418 MB | RSS 329 MB, database 171 MB |
| All rules deleted | RSS 755 MB | Go heap 25 MB, macOS footprint 78 MB (RSS still shows 345 MB: macOS counts freed pages until it needs them) |
| Restart | listening after 2.2 s, RSS 517 MB, database 421 MB | listening after 0.1 s, RSS 66 MB, database 4 MB |

With all 2,000 rules kept, a restart loads the 4.4 million saved candles in 0.1 s and listens after 0.3 s.

## Level 8: news

A rule whose condition is `{"news": {}}` fires once for each new press release of its symbols.

- **Polling, because there is no push.** The Twelve Data WebSocket sends only `price` and `status` events, there are no webhooks, and `/last_change` does not cover press releases. So the news worker asks `/press_releases`.
- **One request per symbol.** About once a minute, one request per symbol serves every news rule on it.
- **What is new.** A release counts for a rule if it came out after the rule was made and the rule has not seen its `id`. A poll asks for releases since the oldest rule on the symbol was made, a day back at most, so a release that shows up late in the API, or while the engine was down, still fires.
- **Exactly once.** Each (rule, symbol) stores the release ids it has seen in the same transaction as its alerts. Ids older than the look-back are dropped, because a poll can no longer return them.
- **The alert** has `triggered_at` = the release time and `values` = `{"title": ..., "release_id": ...}`.
- **Pages.** The API sends at most 10 releases a page, newest first. A poll reads pages until a short one, 5 at most.
- **Refused symbols.** A symbol the API refuses (unknown, or not in the plan) waits 30 minutes before the next try; other errors are retried on the next poll.
- **Translations.** The API lists each language version of a release as its own item, with its own id and time, so each fires once.
- **No backtest.** Backtesting a news rule answers `400` with the reason.

## Nothing fails silently

A request the engine can't serve as asked is a `400` that says what to fix. A rule that can't work after it was taken says why in `GET /rules`.

- **Strict requests.** An unknown field (rule body, ticks), a key in another case (`"Name"`), a key sent twice, an unknown or repeated query parameter, or a body on `GET` or `DELETE` is a `400`.
- **Symbols are checked at create.** Against Twelve Data's own lists (stocks, ETFs, funds, bonds, indices, forex, crypto, commodities: about 415,000 symbols), exact spelling only. `"eth/usd"` is a `400` with `use "ETH/USD"`; `"AAPL:NASDAQ"` is a `400` with the plain symbol. `EVAL:` symbols skip the check. The list is fetched once a day and kept in `symbols.txt` next to the DB, so a restart checks at once. Until the first list loads, a rule on a market symbol is a `503` with `Retry-After: 30`, never a `201`. `GET /symbols?q=eth` searches the list (the page uses it).
- **Daily indicators are checked against the API's own list.** `app/condition/technical_indicators.json` is Twelve Data's `/technical_indicators` (112 indicators). An unknown name, parameter or output, a value that is not one of a parameter's choices, or a whole number outside 1 to 800 is a `400`. The API would quietly use its default for a bad choice (`ma_type=FOO` gives SMA) and ignore an unknown parameter. A rule without `output` reads the API's first line, as the spec says (`stoch` gives `slow_k`).
- **Problems on the rule.** Each rule in `GET /rules` has `problems`: `[{"symbol", "reason"}]`, `[]` when nothing is wrong. They come from the evaluators and clear when the cause goes away: the price stream refused the symbol, a warm-up gave up, the daily data could not be fetched, the API refused an indicator or has no fundamentals for the symbol, a news poll failed, or more releases came out than a poll reads. A backtest answers with `problems` too. The page shows them under the rule.
- **Prices.** `GET /quotes` lists each symbol it has no price for in `missing`, with the reason.

## Choices worth knowing

- **Rule kind.** A rule with a `1day` indicator or a `field` is a daily rule, and its `price` is the close of the last daily candle. Mixing those with intraday indicators is a `400` that says to split the rule.
- **Daily data errors.** An indicator the API refuses makes only the rules that read it false; the symbol's other rules still fire, and the rules show the refusal. A `429` or a server error is tried again on the next pass and never counts as missing data. `detected_at` is when the data arrived.
- **Backtest errors.** A refused request (a bad symbol, indicator or params, or a symbol outside the plan) is a `400` with the API's reason. `EVAL:` symbols have no price history, so a backtest on one is a `400` too. Only an API outage is a `502`.
- **Closed candles only.** A daily candle counts once its day is over in the exchange time zone.
- **New daily rule.** It fires at once if its condition holds on the last closed candle. `triggered_at` is that candle's date at 00:00 UTC. Crosses need the day before, as always.
- **Backtest.** The day before the window only sets the starting state, so a condition that is already true on day 1 does not fire.
- **Limits.** 1,000 symbols per rule; 8 MB per request body. Errors are `{"error": "..."}` and say what to fix.

## Code layout

```
main.go                 calls cmd.Execute; no logic
cmd/                    cobra run modes: serve, loadtest
app/condition/          rule language: parse, operand and operator registries, Step
app/rule/               rules CRUD and their stored state; tells listeners (engine, daily and news workers) about changes
app/engine/             stream: single-writer loop, candles, indicators, state, /eval/ticks
app/indicator/          incremental indicators (one file each)
app/market/             Twelve Data: REST client, credit limiter, WebSocket stream
app/daily/              backtest service, live daily worker
app/news/               news worker: polls press releases, fires news rules
app/quote/              GET /quotes: latest prices for the page
app/symbol/             Twelve Data's symbol lists: the check at create, GET /symbols
app/alert/              alerts store and API
app/ui/                 the page at /, /openapi.json, and Swagger UI at /docs (Swagger UI 5.36.0 from npm, Apache-2.0, in static/swagger)
internal/db/            SQLite open + schema
internal/web/           gin router, middleware, JSON errors, time formats
```

**Adding things.** A new operand is one file in `app/condition` plus one line in its registry. A new operator is one line in the operator table. A new stream indicator is one file in `app/indicator` plus one registry line. A new data source emits ticks into the engine (`engine.Live`), or implements `daily.Source` or `news.Source`.
