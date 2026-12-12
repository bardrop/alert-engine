# Alert engine: design

Task: [twelvedata/hackathon-backend](https://github.com/twelvedata/hackathon-backend), Dec 12, 2026. Code freeze 19:12 Dubai.

## 1. Goal

Hundreds of traders describe events as rules. The engine watches Twelve Data and notifies each trader **exactly once** per firing, even after `kill -9`.

How we are judged, in order:
1. Points: a level counts only if it fully passes hidden checks.
2. Code quality: reliable and correct under load, and **easy to extend**: a new operand, operator or data source is added in one place.
3. Latency.

## 2. Non-goals and anti-goals

- No message bus, no second service, no multi-node, no shards. One process.
- No alert senders (webhook, Telegram). The task stores alerts and serves `GET /alerts`.
- No interface with only one implementation. No "for the future" layers.
- **Anti-goal:** a level that "partly works". It scores 0. Finish a level fully before starting the next.

## 3. Constraints

- Go. `gin.New()` with an explicit middleware chain. `log/slog`. Run modes are cobra commands; `main.go` has no logic.
- Layout `app/<domain>/{controller,service,repository,worker}.go`.
- Standard library first. Tests use `testing` only (no testify, no mock generators).
- `go test -race`, `gofmt`, `golangci-lint` (default settings) pass clean.
- Twelve Data: 610 credits per minute for everything; every REST call costs 1 credit.
- Public HTTPS URL that stays up after 19:12 (the grader keeps testing). Host: Fly.io, one machine, one volume.

## 4. Approaches considered

| | Approach | Verdict |
|---|---|---|
| **A** | One Go binary. One engine goroutine owns all stream state. SQLite (WAL) for rules, state and alerts. | **Chosen.** Fewest parts to break under load. Easiest exactly-once (one transaction). Enough for "hundreds of users, thousands of rules". |
| B | Services on a bus (NATS JetStream + Postgres). | Rejected. No level needs it. Many moving parts, more ways to break, most of the day spent on plumbing. |
| C | Each rule as an expression (CEL/expr) checked on every tick. | Dropped. Loops every rule on every tick. Our rule schema is a fixed JSON tree anyway. |

## 5. Architecture

```mermaid
flowchart TB
  subgraph Sources["Data sources: each emits events, knows nothing else"]
    WS["market worker: WebSocket ticks"]
    EV["POST /eval/ticks"]
    TS["REST /time_series: warm-up candles"]
  end
  Sources --> IN["engine input channel (bounded)"]
  IN --> LOOP["engine loop, one goroutine:<br/>take a batch, apply, commit, ack"]
  LOOP --> IDX["symbol to rules index"]
  LOOP --> ST["per symbol: last tick, candles, indicators"]
  LOOP --> RS["per rule and symbol: last result, previous values, fire_seq"]
  LOOP --> TX["one SQLite transaction per batch:<br/>alerts + rule_state + symbol_state"]
  subgraph Daily["Daily path"]
    DW["daily worker and backtest"] --> REST["Twelve Data REST:<br/>credit limiter, wait on 429"]
    DW --> EVAL2["same condition package"]
    DW --> TX2["alerts: INSERT OR IGNORE by alert_id"]
  end
  API["gin API: rules, alerts, backtest, eval, openapi.json, UI"] --> LOOP
  API --> Daily
```

## 6. Rules: parsing and meaning (decided)

**Parsing.** `condition` is a tree: `{"all": [...]}`, `{"any": [...]}` or `{"left", "op", "right"}`. An operand is an object with exactly one key; the key picks the operand from a registry. Errors name the exact path and the fix, for example:
`condition.all[1].left: unknown operand "vibes"; use one of: field, indicator, price, value`.

**Rule kind.** A rule is **daily** if any operand is an indicator with interval `1day` or a `field`. Otherwise it is a **stream** rule. A rule that mixes `1day` with intraday intervals is rejected with `400`.

**Operands.**
- `value`: a constant.
- `price`: stream rule: price of the latest tick. Daily rule: close of the latest closed daily candle.
- `indicator`: `{"name", "interval", ...params}`.
  - Stream intervals: `1min 5min 15min 30min 45min 1h 2h 4h`. Daily: `1day`. Anything else: `400`.
  - Stream: only `sma ema rsi macd bbands roc`, computed by us (level 4).
  - Daily: any indicator in Twelve Data's own list, checked at create against a snapshot of `/technical_indicators` in `app/condition/technical_indicators.json` (112 indicators, with each one's parameters, their types and choices, and its outputs). An unknown name, parameter or output is a `400`; so is a choice not in the list and a whole number outside 1 to 800, which the API also refuses. *(Why: the API answers a bad choice with its default, `ma_type=FOO` gives SMA, and ignores an unknown parameter, so the rule would run on something the user did not ask for.)* Choices are matched in any case and stored in the API's spelling.
  - Multi-output indicators take an optional `"output"` (for example `"macd_signal"`). The default is the first line the API returns (`macd`, `upper_band`; `stoch` gives `slow_k`, though the list names its outputs in another order).
- `field`: `"<endpoint>.<path>"`, for example `earnings.earnings.0.surprise_prc`. A number in the path is an array index. If the path is missing, every comparison with it is false. Daily rules only.

**Operators.** `gt gte lt lte` compare current values. `crosses_above`: previous `left <= right` and now `left > right`. `crosses_below` is the reverse.
- Each comparison node keeps its previous `(left, right)` per rule and symbol.
- With no previous values, a cross is false. So the first tick never crosses.
- A missing value (indicator not warm yet, missing field) makes the comparison false and clears the previous values.
- A warm-up and a correction change the past, so neither is a crossing. After a warm-up the previous values are set to the new readings, with no firing (`Rebase`). A correction rechecks the rules with crosses held false (`Recheck`): a level that now holds fires, a cross does not.

**Firing.** Per (rule, symbol), keep `last` (bool, starts false).
- On every evaluation: if `now && !last`, fire. Then set `last = now`.
- So a rule fires when the condition becomes true, and fires again only after it was false.
- `triggered_at` is the tick or candle time. `detected_at` is the wall clock when the engine evaluated it.

**When rules are evaluated.**
- Stream rules: on every tick of their symbol. Indicators change only when a candle closes.
- Daily rules: on each closed daily candle.

## 7. Extension points: one place each

| To add | Touch only | Why nothing else changes |
|---|---|---|
| Operand | 1 file in `app/condition/` + 1 line in the `operands` map | The parser looks up the JSON key. The evaluator calls `Value(env)`. |
| Operator | 1 entry in the `operators` table | Evaluation goes through the table. Crosses read previous values from the same node state. |
| Stream indicator | 1 file in `app/indicator/` + 1 line in its registry | Candles call `Add(close)`. Rules only read a number. |
| Data source | 1 worker that emits `Tick` or `Candle` into the engine (or fetches for the daily path) | The engine only sees events. It never knows the source. |

The registries are not speculative: today they hold 4 operands, 6 operators, 6 indicators and 3 stream sources.

## 8. Stream path (levels 2, 4, 5)

- **One code path.** WebSocket ticks and `/eval/ticks` both become engine events.
  - The engine reads them from one bounded channel. A full channel blocks the reader, which keeps memory bounded. We never drop ticks, because a dropped tick can mean a missed crossing.
- **Batches.** The loop blocks for one event, then drains up to 1,000 more without waiting. It applies all of them in order, then commits once. This gives low latency when quiet and high throughput under a flood.
- **Index.** `map[symbol][]*ruleSlot`. A tick checks only its own symbol's rules (level 5).
- **Candles.** Per (symbol, interval), built from each price's minute, never the wall clock.
  - A live tick has two times (the organizers' answer). The WebSocket timestamp is the minute the price belongs to: it picks the bucket. The arrival is when the price happened: it is `triggered_at`. An eval tick has one time, used for both.
  - Buckets are aligned to UTC.
  - A candle closes when the first tick of a later bucket arrives. Its close goes to that interval's indicators. An interval with no ticks makes no candle, as in Twelve Data's `/time_series`, which skips minutes with no trades.
  - **Corrections.** A price for an older minute than the symbol's newest sets the close of that minute's closed candle (or fills a gap), unless a later minute of that candle set the close. Each candle remembers the time of the price that set its close, and the database saves it with the candle, so a restarted engine decides the same way. For candles from the API it is unknown, so the bucket's final minute is assumed. The indicators are rebuilt on the changed history. The correction is not the current price; if it changed the candles, the symbol's rules are checked again at once, with crosses held false. *(Our call: a level that now holds fires at the earliest moment the new value is known. A cross would compare a rewritten past with the present, so it is not one.)*
  - A stamp more than a minute after the arrival is not trusted (it would make every later price look late): the arrival minute is used.
- **Indicators.** One instance per (symbol, interval, name, params), shared by every rule that uses it. Each is incremental: O(1) work per candle.
  - **Formulas.**
    - SMA.
    - EMA, seeded with the SMA of the first n closes.
    - RSI with Wilder smoothing.
    - MACD = EMA(fast) − EMA(slow); signal = EMA(signal) of MACD; hist = MACD − signal.
    - BBands = SMA ± sd × population std dev.
    - ROC = (close / close n candles ago − 1) × 100.
  - **Defaults** are the API's: rsi 14, macd 12/26/9, bbands 20/2/SMA.
  - **Readiness.** An indicator gives no value until it has enough candles (SMA after n, RSI after n+1). Until then the comparison is false. On a live symbol it also waits for its full need (`indicator.Need`): that many closed candles, or a landed warm-up that asked for that many (the API may have fewer). Without that wait, a rule that adds RSI 14 to a series holding 33 candles would read a seed 0.2–0.65% off until its warm-up lands. The size of the last warm-up is saved per series (`symbol_state.warmed`), so a series the API filled short stays ready after a restart, and a true rule does not fire again. The ready instances are saved too (`symbol_state.ready`, always written), and a restart marks exactly those ready. A series loaded from the database makes no other instance ready until its boot warm-up lands or gives up (`series.restored`): its candles may hold a hole that was open at the kill, or one the downtime made. State saved before ready lists existed (no `ready` key) marks by candle count once, as before. `EVAL:` indicators are read as soon as they are ready, like the graders' reference.
  - **Gaps after a warm-up.** The REST API is often 1–5 min behind the stream, so a warm-up can end before the first live candle with buckets missing between (an RSI was 15% off on Fly). A landed warm-up counts toward readiness only once the series' first live candle in this process shows where it ends (`series.gap`). Every bucket after the API's newest candle and before the first live one that the series holds no candle for counts, so a late price, or a candle saved before a restart, that fills one does not hide the others. Buckets older than the series' oldest candle have left the window. It is no hole if the API's newest candle is over `maxAPILag` (10 min) old at the fetch: a quiet symbol or a closed market. Once the API has the live bucket, what it still lacks before it had no trades, since the API makes no candle for those. While a hole is open, the warm-up is asked again every 30 s, up to 15 times (7.5 min; `refillWait`, `maxRefills`), so a value comes at most 30 s after the API catches up. Each refill goes from the warm-up budget and in the series' warm-up context, so it stops if the series goes. It asks for what the series keeps when it goes out, as a rule that needs more may have come meanwhile, and for nothing if the hole closed meanwhile (`refillDue`). It also asks for nothing while another warm-up of the series is on its way (`series.fetching`, counted up when one starts and down when it lands or gives up), such as a new rule's waiting for a credit: that one brings the API's newest candles, and its landing checks the hole again and plans the next refill. The skipped refill still counts as a try. If another warm-up landed meanwhile (`series.landed`, by the real clock), the API was just asked: the refill waits until `refillWait` after that landing, as the same try. So a refill never asks less than 30 s after the series last got candles, as when a new rule's warm-up waited for the credit-minute reset and landed just before the refill's time. A failed refill counts as one try. After the last, the hole is read across and shown on the rules (`history <interval>` problem). Readiness is sticky per indicator instance, and a restart marks the instances saved as ready (see Readiness): a missing value reads as false, so a value that went and came back would fire a level rule twice.
  - **History.** A live (symbol, interval) keeps what its indicators need to be ready (`indicator.Need`): the window for SMA, BBands and ROC; for EMA, RSI and MACD, enough candles after the seed that its weight is under 1e-4 (EMA 9: 56, RSI 14: 145, MACD 12/26/9: 206). At most 1,599: MACD with slow and signal 800 needs that many before its first value. So every indicator is ready again right after a restart, and a true rule does not fire a second time when its indicator comes back. A test checks every indicator against its need. A new rule that needs more grows the series and warms it up again; when the last rule that needs it goes, it shrinks, and with no indicator left it goes. When the window slides past its bound, the indicators are rebuilt on it, so a running EMA reads the same as one rebuilt after a restart.
  - **Why this matters most for `EVAL:` symbols.** They have no warm-up, so the seeding rule decides the value. After a warm-up the seed's weight is under 1e-4, so on real symbols the seeding barely moves the value.
  - Non-`EVAL:` symbols warm up from `/time_series` (1 credit, the closed candles the series needs; again only when a new rule needs more). Candles built from ticks that are newer than the API's last one are kept.
    - A failed fetch is tried again after 30 s, the wait doubling up to 10 min, 8 tries at most. A refused fetch (a 4xx but 429) is not tried again. Meanwhile the indicators warm from live candles.
    - If the API's candles cover the bucket of the open candle saved before a restart, that candle is stale and is dropped, so it cannot close later with an old price.
  - `EVAL:` symbols never call the API. Instead, from their first tick they keep the last 1,599 closed candles of every supported stream interval. A new indicator replays that history, so it sees the same candles it would have seen had it existed from the start. *(Our call: this is what "handled the same way as WebSocket ticks" means when a rule is added mid-stream.)*
  - **Drops.** A live symbol leaves memory and the database when its last rule goes. An `EVAL:` symbol with no rule leaves after a minute with no tick (`evalIdle`); only its last tick time stays, so an older tick is still refused. After 16,384 or more candles are dropped, the engine gives memory back to the OS and free pages back to the disk (`PRAGMA incremental_vacuum`), at most once a minute.
- **`/eval/ticks`.** The engine first checks every tick in the request: symbols must start with `EVAL:`, prices must be above 0, and no tick may be before the last tick of its symbol (in the request or in saved state). If any tick fails, the reply is `400` and nothing is applied. Otherwise the engine applies the ticks, commits, and only then replies `200 {"accepted": N}`.
- **Subscriptions.** The market worker keeps one WebSocket connection.
  - Creating a stream rule on a new symbol subscribes it at once. Deleting the last rule on a symbol unsubscribes it at once, which frees its stream slot; then the symbols the feed refused are asked for again. Every minute, up to 100 refused symbols are asked again too, and the rest if any get in: slots can free up outside the engine.
  - Subscribes and unsubscribes go one at a time, at least 1 s apart, at most 100 symbols each: Twelve Data takes at most 100 client events a minute, and answers a small subscribe in a fraction of a second but a big one slowly or never.
  - Symbols are asked for first come, first asked: by when their first rule came. The feed takes a subscribe's symbols in order, up to the plan's limit (about 500 per key). The engine adds rules oldest first at start, so after a restart the symbols that streamed before come first again.
  - It sends a heartbeat every 10 s. A subscribe with no reply after 5 s gets a heartbeat as a probe. If nothing at all comes in the 5 s after it, the connection has stalled and is replaced. While the probe is answered, or prices still come, the reply is waited for up to 60 s. A connection that answers no heartbeat for 30 s is replaced, even while its prices come. It reconnects with backoff (max 5 s) and resubscribes everything, the symbols the last connection had first.
  - These checks leave out the time the reader spends handing prices to the engine. That can wait while the engine's queue is full, as in a mass delete, and replies sit unread meanwhile, which is not Twelve Data's silence. Before this, a mass delete of 10,000 rules caused 5 needless reconnects in 3 minutes, each one losing unread prices and leaving symbols without prices for 10–20 s. An `unsubscribe-status` reply also shows the connection is alive, since Twelve Data reads a client's events in order and a probe's reply can come late behind slow unsubscribes. Prices show a connection is alive, not that it still answers, since a stalled connection keeps sending them: so they buy a late reply time only up to the 30 s heartbeat check. Before this, a busy Twelve Data during a mass delete on a full key left a subscribe and its probe unanswered for 10 s while prices came, and the reconnect asked for 1,269 symbols again. When a connection ends, the log says how long ago its last message came (`last_message_ago`), which tells one that still sent prices but stopped answering from one that went silent.
  - At process start it first closes every older connection of the key: a hard kill leaves a dead one that holds stream slots for half an hour or more. Twelve Data keeps at most 3 connections per key and closes the oldest a moment after a 4th opens, so the worker opens 2 extra connections, then its own, and keeps the 2 open for 5 s before it closes them. Then the refused symbols are asked again. A later refusal that says the key is full ("no credits are left") starts the same sweep beside the live connection, at most once every 5 minutes, so slots a dead connection holds are freed whenever it happens.

## 9. Exactly-once (levels 2, 3)

- **Stream alert ID:** `alert_id = <rule_id>:<symbol>:<fire_seq>`.
  - `fire_seq` lives in the rule state and goes up by one per firing.
  - We do not use the tick time as the key: Twelve Data timestamps are in seconds, so a rule can legitimately fire twice in the same second.
- **One transaction per batch** writes the new alerts, the changed rule states and the changed symbol states together. After a crash, either all of a batch is saved or none of it is. There is no state where an alert exists but the engine thinks the rule has not fired, or the reverse.
- **Fail-stop.** If a commit fails, the process exits and the restart reloads the last good state. In-memory state never runs ahead of disk.
- **Daily alert ID:** `alert_id = <rule_id>:<symbol>:<date>`. A daily rule can fire at most once per candle, so the date is a natural key. Live daily evaluation keeps the same per (rule, symbol) state as the stream, and writes the alert and the state in one transaction.
- **Stored IDs.** The daily and news workers insert alerts with `ON CONFLICT DO NOTHING`, so an ID already stored is a no-op (for example a news release re-dated after its id left the seen set). The stream loop keeps a plain insert: a repeat there would mean its state and alerts went out of step, so it fails stop.

## 10. Restart (level 3)

On start, the engine:
1. Loads rules, `rule_state` and `symbol_state`, and the saved candles of the symbols that rules read. Saved state of a symbol no rule reads is deleted (an `EVAL:` one keeps only its last tick time). A database from before `candle_blocks` is converted once.
2. Builds the index.
3. Starts HTTP.
4. Connects the WebSocket and subscribes.

Restored state means an always-true rule stays `last = true` and does not fire again. Rules created right after a restart fire within seconds, because subscribing happens on create.

## 11. Daily path (levels 1, 6, 7, 8)

- **REST client.** Every call goes through a credit limiter per wall-clock minute. Each user of the API has its own: stream warm-ups, the daily worker, backtests and the news worker 140 a minute each, prices for the page 40 (600 of 610, 10 spare), so none can starve another. The budgets are named constants in `cmd/serve.go`. On `429`, every budget waits for the next minute, as the credits belong to the whole key (the limiters share a `market.Key`), and the client does not retry right away. A backtest has a trader waiting, so once its own budget is spent it may use what the daily and news budgets left that minute. At start, Twelve Data's own count of the minute (`/api_usage`) is set on the key, and the key stops at 600, the budgets' sum, so a restart does not spend past the plan in the minute the old process left, and other callers of the key keep 10. A caller whose deadline comes before the next credit gets `market.ErrNoCredits` at once instead of waiting it out: `/quotes` then says the minute's credits are spent, and logs failed asks at most once a minute.
- **One cache, shared calls.** All clients but the warm-ups share one `market.Cache`, so no answer is paid for twice. Each still spends from its own limiter.
  - A reply is reused for 10 minutes (`market.CacheTTL`), whichever client fetched it. Keys are path and query, never the API key, so they are safe to log.
  - A request in flight is shared, and a caller that leaves fails only itself. The request waits for a credit only while someone waits for it: if all callers leave before that, it stops and spends nothing, so asking and leaving at once cannot drain a budget, and a later caller starts a new request. Once its credit is spent, it finishes and fills the cache even if all have left. A caller that has already left starts no request.
  - History lengths are rounded up to 31, 101 or 1,001 rows, and each caller still gets exactly the rows it asked for. The daily worker fetches 31, so a backtest of up to 30 days reuses its reply.
  - Warm-ups have no cache: each (symbol, interval) warms once per process (again only for more candles), so a cached warm-up (up to ~200 KB) is never read again.
  - The cache holds at most 64 MB. Past that, expired replies go first, then the oldest.
- **No credit on dead work.** A fetch is made only for data a rule still reads. The daily and news workers count the rules on each symbol (`rule.Readers`); each live series has one context for its warm-ups. When a symbol loses its last rule (for a warm-up: when its series goes), a fetch not yet made is skipped, and one waiting for a slot or a credit stops and spends nothing. The daily worker also leaves out rules deleted since its pass began, so it fetches no indicator only they read. A fetch already paid still lands and is ignored. A series that only shrinks keeps its warm-up.
- **Backtest** (`GET .../backtest?days=N`):
  - Fetch the daily `time_series` (closed candles only: today's open candle is dropped). Fetch each daily indicator from its API endpoint with the same params, and each `field` endpoint once.
  - Evaluate day by day in date order. The day before the window only sets the starting state and emits nothing.
  - A "trading day" is a day that has a daily candle from the API for that symbol.
- **Live daily alerts** use the same state model as the stream: per (rule, symbol) `last`, previous values and `last_date`, saved in the same transaction as the alert.
  - **At creation** the rule is evaluated on the last closed candle with `last = false`, like S01 on the stream. So an always-true daily rule fires once, right away, with `triggered_at` = that candle's date. This also shows that daily prices come from the last trading day (level 7). *(Our call.)*
  - **After that,** the worker evaluates each new closed candle in date order, and catches up on missed days after downtime.
  - **No full-window replay for live alerts.** A `field` is today's value, so a replay would apply it to past days and could add or drop firings.
  - **Backtest stays a pure replay,** because the README says a `field` is the same for every day of its window.
- **Errors.** One test decides what the API refused for good: `market.Rejected`, an API error with a 4xx code but 429. The daily worker, the news worker, `/quotes` and the warm-up all use it.
  - An indicator the API refuses is missing for the rules that read it, so they are false, and their `problems` say why. The symbol's other rules still fire. So does a fundamentals endpoint the API has no data for (an ETF has no earnings).
  - A `429`, a server error or a network error fails the fetch, and the next pass tries again. It never counts as missing data.
  - `detected_at` is taken when the data has arrived.
  - A backtest answers `400` with the reason for a refused request and for `EVAL:` symbols, which have no history, and `502` only for an outage.
- **Credits.** The worker fetches each symbol once for all its daily rules (time series, each distinct indicator, each fundamentals endpoint) and holds it. It fetches again only when a new daily candle may have closed (the next exchange midnight plus 75 minutes: an hour for a daylight saving shift, plus the 10 minutes a cached reply may be old, so the reply it reads is never from before the close), when the data is a day old, or when a new rule reads something it does not hold. Backtests cost at most `symbols × (1 + indicators + endpoints)`, and at most 100 per request; what is in the shared cache or in flight is free.

## 11b. News path (level 8)

- **No push exists** for press releases (the WebSocket has only `price` and `status` events, no webhooks, and `/last_change` does not cover them), so the news worker polls `/press_releases`.
- **Rule:** `{"news": {}}` as the whole condition; it takes no options. It fires once for each release of its symbols that came out after the rule was made. *(Our call.)*
- **One poll per symbol** about once a minute serves every news rule on it. It asks for releases since the oldest rule on the symbol was made, a day back at most, with `timezone=UTC`, 10 a page, until a short page (5 pages at most). A release that shows up late in the API, or during downtime, still fires.
- **Exactly once:** each (rule, symbol) stores the release ids it has seen in `rule_state`, in the same transaction as the alerts; `alert_id` is `<rule_id>:<symbol>:news:<release id>`. Ids older than the look-back are dropped, and older releases are ignored, so dropping them cannot bring one back.
- Each language version of a release is its own item in the API (own id and time), so each fires once. A symbol the API refuses waits 30 minutes.

## 11c. Problems: nothing fails without a word

A rule can stop working after it was taken: the feed refuses its symbol, a warm-up gives up, the API refuses an indicator. Each evaluator (engine, daily worker, news worker) implements `rule.Diagnoser`: `Problems(rule) []Problem`. It keeps its problems in a `rule.ProblemSet` by symbol and topic (`feed`, `history 5min`, `data`, `indicator <key>`, `fundamentals <endpoint>`, `news`), sets one when it sees the cause and clears it when the cause goes away. `GET /rules` and the create answer ask each evaluator for the rule's problems and show them as `problems: [{"symbol", "reason"}]`, `[]` when there are none. A backtest answers with `problems` too. Problems live in memory: after a restart each evaluator finds them again on its first pass.

The feed's `subscribe-status` lists the symbols it took and refused (checked live on 2026-12-12: `"status": "warning"` with `success` and `fails` when some failed, `"error"` when all did); each reaches the engine.

## 11d. Symbols

A rule's symbols are checked at create against Twelve Data's eight free lists (about 415,000 symbols), exact spelling: a symbol in another case is a `400` that names the right spelling, and an exchange suffix is a `400` with the plain symbol. `EVAL:` symbols skip the check. Stored rules are never checked again, so a boot never fails on a delisted symbol.
- The list is one slice sorted by lowercase form: one binary search finds a symbol and every spelling of it (17 MB; a set plus a lowercase map took 50 MB). `GET /symbols?q=` uses the same search for the page.
- It is kept in `symbols.txt` next to the DB, written to a temp file, synced and renamed, and loaded before the server listens, so a restart checks rules at once. It is fetched again once a day; a failed fetch keeps the old list. Until the first list loads, a rule on a market symbol is a `503` with `Retry-After`: never a `201` for a symbol that was not checked.

## 12. Storage (SQLite, WAL, pure-Go driver `modernc.org/sqlite`)

```
rules        rule_id PK, user_id, name, symbols (json), condition (json), kind, created_at
alerts       alert_id PK, user_id, rule_id, symbol, triggered_at, detected_at, values (json)
             index (user_id, detected_at)
rule_state   (rule_id, symbol) PK, state (json: last, fire_seq, prev values per comparison)
symbol_state symbol PK, state (json: last tick, open candles, last warm-up size per interval)
candle_blocks (symbol, interval, block) PK, WITHOUT ROWID; candles (blob: 64 closed candles, 24 bytes each)
```

The file uses 8 KiB pages and incremental auto-vacuum, so dropped candles give their pages back. Packing 64 candles to a row cut the file from 418 MB to 171 MB for 2,000 symbols, and a restart reads 4.4 million candles in 0.1 s.

## 13. API

As in the task README:
- `POST/GET /users/{id}/rules`, `DELETE /users/{id}/rules/{rule_id}`
- `GET /users/{id}/alerts?since=` (by `detected_at`, oldest first)
- `GET .../backtest?days=`
- `POST /eval/ticks` (public, as the task asks)
- `GET /quotes?symbols=` (latest prices, for the page; each symbol without one is in `missing`, with why)
- `GET /symbols?q=&limit=` (symbol search, for the page)

Every error is `{"error": "..."}` and says what to fix. `GET /openapi.json` describes every endpoint and the rule schema, for people and AI agents. `GET /docs` shows it with Swagger UI 5.36.0, bundled in the binary (from npm, hash checked, Apache-2.0): the page calls only this server, never a CDN or swagger.io's validator. Its files are served gzipped and cached for good, as their path names the version. `GET /healthz` is used by Fly.

Requests are strict: an unknown field, a key in another case, a key sent twice, an unknown or repeated query parameter, or a body on `GET` or `DELETE` is a `400`. *(Why: each would otherwise be ignored without a word, and the client would think it was obeyed.)*

Middleware, in order: a log line the first time each client IP (`Fly-Client-IP`) is seen since start (at most 10,000 kept, then the set is cleared), recover (JSON 500), slog request log (debug level, so `LOG_LEVEL=debug` shows every request; a 5xx is a warning and a handler error an error), a check that `GET`, `HEAD` and `DELETE` carry no body, request body limit. Each route lists the query parameters it takes. No auth: the task asks for public endpoints.

## 14. Code layout

```
main.go                      cmd.Execute(), nothing else
cmd/root.go, cmd/serve.go    cobra; config from flags and env
app/rule/                    controller, service (validate, CRUD), repository
app/alert/                   controller, repository
app/condition/               parse + evaluate (pure): operand registry, operator table, all/any
app/indicator/               sma, ema, rsi, macd, bbands, roc (pure, incremental)
app/engine/                  service (loop, index, candles, firing), repository (state, alerts), controller (/eval/ticks)
app/market/                  Twelve Data: REST client + credit limiter, WebSocket worker
app/daily/                   service (backtest, live daily evaluation), worker
app/news/                    news worker (polls press releases)
app/quote/                   GET /quotes: latest prices for the page
internal/db, internal/web    SQLite open + migrations; gin setup + middleware + JSON errors
web/                         UI (level 9), embedded
```

## 15. Testing

- `condition`: table tests for parsing (all `V01`-`V08`, exact error paths) and for meaning (crosses, firing edge, all/any, missing values).
- `indicator`: values against known API numbers (`evals/public_candles.json`: `sma_20`, `rsi_14`).
- `engine`: feed eval ticks, check alerts. Restart test: same DB file, new engine, more ticks, no repeats.
- **Randomized check against a reference:** random rules and random tick streams go through the real engine and through a tiny, obviously-correct reference evaluator (no index, no batching, recompute everything). Alerts must match exactly. Same seed, same run.
- **Invariants**, each with a test:
  - a symbol's newest minute never goes back: an older live minute is a correction, and `/eval/ticks` rejects an older tick;
  - `fire_seq` only grows;
  - a batch is committed before it is acked.
- End to end: `evals/run_evals.py` against local and against Fly, plus the `kill -9` check.

## 16. Order of work

L2 stream → L3 restart → L1 daily → L4 stream indicators → L6 fields → L5 load check → L9 UI → L7, L8 if time allows.
Deploy to Fly in the first hour and keep it live.

## 17. Calls left to the builder

Each is marked as our call in the README:
- Supported extra intervals.
- The `output` default for multi-output indicators.
- Batch size.
- Warm-up size.
- Whether `/eval/ticks` accepts equal timestamps (yes: only earlier ones are rejected).
