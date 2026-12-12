-- Times are unix nanoseconds (INTEGER). JSON columns hold small documents.

CREATE TABLE IF NOT EXISTS rules (
    rule_id    TEXT PRIMARY KEY,
    user_id    TEXT NOT NULL,
    name       TEXT NOT NULL,
    symbols    TEXT NOT NULL,      -- JSON array
    condition  TEXT NOT NULL,      -- JSON tree, as the user sent it
    kind       TEXT NOT NULL,      -- stream | daily
    created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS rules_user ON rules (user_id, created_at);

-- alert_id is deterministic (rule:symbol:fire_seq or rule:symbol:date), so a
-- firing can never be stored twice.
CREATE TABLE IF NOT EXISTS alerts (
    alert_id     TEXT PRIMARY KEY,
    user_id      TEXT NOT NULL,
    rule_id      TEXT NOT NULL,
    symbol       TEXT NOT NULL,
    triggered_at INTEGER NOT NULL,
    detected_at  INTEGER NOT NULL,
    "values"     TEXT NOT NULL     -- JSON object
);
CREATE INDEX IF NOT EXISTS alerts_user_detected ON alerts (user_id, detected_at);

-- Per (rule, symbol) firing state, written in the same transaction as its alerts.
CREATE TABLE IF NOT EXISTS rule_state (
    rule_id TEXT NOT NULL,
    symbol  TEXT NOT NULL,
    state   TEXT NOT NULL,         -- JSON
    PRIMARY KEY (rule_id, symbol)
);

-- Per symbol stream state: last tick, open candles and last warm-up sizes.
CREATE TABLE IF NOT EXISTS symbol_state (
    symbol TEXT PRIMARY KEY,
    state  TEXT NOT NULL           -- JSON
);

-- Closed candles (bounded history per symbol and interval), 64 to a row:
-- block is start / (64 * interval). candles packs each candle as three
-- little-endian 8-byte values: start (unix ns), close (float64) and last, the
-- unix ns of the price that set close (0 if unknown, from the API).
-- Indicators are rebuilt from these on start, so their internals are never
-- stored.
CREATE TABLE IF NOT EXISTS candle_blocks (
    symbol   TEXT NOT NULL,
    interval TEXT NOT NULL,
    block    INTEGER NOT NULL,
    candles  BLOB NOT NULL,
    PRIMARY KEY (symbol, interval, block)
) WITHOUT ROWID;
