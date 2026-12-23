-- Tables for the derived topics. Each takes the topic's JSON rows as they are
-- (FORMAT JSONEachRow), so the sink never reshapes a row. The sink applies this file
-- when it starts; every statement is idempotent (IF NOT EXISTS).
--
-- Times arrive as milliseconds (ts, minute, at); `time` is an alias over them, so it
-- costs no storage. Prices are integer millionths. ReplacingMergeTree keeps one row per
-- sorting key, the newest insert, so a replayed or redelivered row is stored once and
-- a late correction to a minute's depth row replaces the early one. Read with FINAL (or
-- argMax) for exact counts before background merges finish.
--
-- Retention is sized for one 200 GB disk (ADR 0020): top of book 21 days, per-minute depth
-- 30, 15-minute books 14. Trades, gaps, lifecycle events, names and the hourly liquidity
-- are small and kept. A TTL changes in two places: the CREATE, for a fresh database, and
-- an ALTER after it, for the live one (ClickHouse does nothing if it's already that).
--
-- The three big tables (tob, depth_1m, books_15m) don't store the row id: their sorting
-- key is the same identity the id is computed from, and a 128-bit random id would be
-- most of each row's compressed size. `id` is EPHEMERAL there: accepted on insert, not
-- stored. The sink names the columns it inserts, so the JSON's id field is still checked.

CREATE DATABASE IF NOT EXISTS pm;

CREATE TABLE IF NOT EXISTS pm.trades
(
    id FixedString(32),
    market LowCardinality(String),
    asset_id LowCardinality(String),
    ts Int64 CODEC(DoubleDelta, ZSTD(1)),
    time DateTime64(3, 'UTC') ALIAS fromUnixTimestamp64Milli(ts),
    price Nullable(UInt32) CODEC(ZSTD(1)),
    size Nullable(Float64) CODEC(ZSTD(1)),
    side LowCardinality(Nullable(String)),
    fee_rate_bps Nullable(String) CODEC(ZSTD(1)),
    tx_hash Nullable(String) CODEC(ZSTD(1)),
    _inserted DateTime64(3, 'UTC') DEFAULT now64(3) CODEC(Delta, ZSTD(1))
)
ENGINE = ReplacingMergeTree(_inserted)
PARTITION BY toYYYYMM(fromUnixTimestamp64Milli(ts))
ORDER BY (asset_id, ts, id);

CREATE TABLE IF NOT EXISTS pm.tob
(
    id String EPHEMERAL,
    market LowCardinality(String),
    asset_id LowCardinality(String),
    ts Int64 CODEC(DoubleDelta, ZSTD(1)),
    time DateTime64(3, 'UTC') ALIAS fromUnixTimestamp64Milli(ts),
    epoch LowCardinality(String),
    seq UInt64 CODEC(Delta, ZSTD(1)), -- 0 if the source sent none (the key can't hold NULL)
    bid Nullable(UInt32) CODEC(Delta, ZSTD(1)),
    bid_size Nullable(Float64) CODEC(ZSTD(1)),
    ask Nullable(UInt32) CODEC(Delta, ZSTD(1)),
    ask_size Nullable(Float64) CODEC(ZSTD(1)),
    _inserted DateTime64(3, 'UTC') DEFAULT now64(3) CODEC(Delta, ZSTD(1))
)
ENGINE = ReplacingMergeTree(_inserted)
PARTITION BY toYYYYMMDD(fromUnixTimestamp64Milli(ts))
ORDER BY (asset_id, ts, epoch, seq)
TTL toDateTime(fromUnixTimestamp64Milli(ts)) + INTERVAL 21 DAY DELETE;

CREATE TABLE IF NOT EXISTS pm.depth_1m
(
    id String EPHEMERAL,
    market LowCardinality(String),
    asset_id LowCardinality(String),
    minute Int64 CODEC(DoubleDelta, ZSTD(1)),
    time DateTime64(3, 'UTC') ALIAS fromUnixTimestamp64Milli(minute),
    bid Nullable(UInt32) CODEC(Delta, ZSTD(1)),
    bid_size Nullable(Float64) CODEC(ZSTD(1)),
    ask Nullable(UInt32) CODEC(Delta, ZSTD(1)),
    ask_size Nullable(Float64) CODEC(ZSTD(1)),
    bid_levels UInt16 CODEC(ZSTD(1)),
    ask_levels UInt16 CODEC(ZSTD(1)),
    mid Nullable(UInt32) CODEC(Delta, ZSTD(1)),
    spread Nullable(Int32) CODEC(ZSTD(1)),
    bid_depth_1c Nullable(Float64) CODEC(ZSTD(1)),
    ask_depth_1c Nullable(Float64) CODEC(ZSTD(1)),
    bid_depth_5c Nullable(Float64) CODEC(ZSTD(1)),
    ask_depth_5c Nullable(Float64) CODEC(ZSTD(1)),
    bid_depth_10c Nullable(Float64) CODEC(ZSTD(1)),
    ask_depth_10c Nullable(Float64) CODEC(ZSTD(1)),
    bid_notional_5c Nullable(Float64) CODEC(ZSTD(1)),
    ask_notional_5c Nullable(Float64) CODEC(ZSTD(1)),
    _inserted DateTime64(3, 'UTC') DEFAULT now64(3) CODEC(Delta, ZSTD(1))
)
ENGINE = ReplacingMergeTree(_inserted)
PARTITION BY toYYYYMM(fromUnixTimestamp64Milli(minute))
ORDER BY (asset_id, minute)
TTL toDateTime(fromUnixTimestamp64Milli(minute)) + INTERVAL 30 DAY DELETE;

ALTER TABLE pm.depth_1m
    MODIFY TTL toDateTime(fromUnixTimestamp64Milli(minute)) + INTERVAL 30 DAY DELETE;

CREATE TABLE IF NOT EXISTS pm.books_15m
(
    id String EPHEMERAL,
    market LowCardinality(String),
    asset_id LowCardinality(String),
    at Int64 CODEC(DoubleDelta, ZSTD(1)),
    time DateTime64(3, 'UTC') ALIAS fromUnixTimestamp64Milli(at),
    epoch LowCardinality(String),
    seq Nullable(UInt64) CODEC(ZSTD(1)),
    bids Array(Tuple(UInt32, Float64)) CODEC(ZSTD(3)),
    asks Array(Tuple(UInt32, Float64)) CODEC(ZSTD(3)),
    bid_levels UInt16 CODEC(ZSTD(1)),
    ask_levels UInt16 CODEC(ZSTD(1)),
    _inserted DateTime64(3, 'UTC') DEFAULT now64(3) CODEC(Delta, ZSTD(1))
)
ENGINE = ReplacingMergeTree(_inserted)
PARTITION BY toYYYYMM(fromUnixTimestamp64Milli(at))
ORDER BY (asset_id, at)
TTL toDateTime(fromUnixTimestamp64Milli(at)) + INTERVAL 14 DAY DELETE;

CREATE TABLE IF NOT EXISTS pm.gaps
(
    id FixedString(32),
    kind LowCardinality(String),
    market Nullable(String),
    asset_id Nullable(String),
    epoch Nullable(String),
    first_missing_seq Nullable(UInt64),
    last_missing_seq Nullable(UInt64),
    missing Nullable(UInt64),
    ts Nullable(Int64),
    conn Nullable(String),
    from_ns Nullable(Int64),
    to_ns Nullable(Int64),
    seconds Nullable(Float64),
    reason Nullable(String),
    _inserted DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(_inserted)
ORDER BY (kind, id);

CREATE TABLE IF NOT EXISTS pm.lifecycle
(
    id FixedString(32),
    kind LowCardinality(String),
    market String,
    ts Nullable(Int64),
    slug Nullable(String),
    question Nullable(String),
    assets_ids Array(String),
    outcomes Array(String),
    winning_asset_id Nullable(String),
    winning_outcome Nullable(String),
    asset_id Nullable(String),
    old_tick_size Nullable(String),
    new_tick_size Nullable(String),
    _inserted DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(_inserted)
ORDER BY (kind, market, id);

-- What each outcome token's market is called, from capture's listing: one row per token.
-- A newer listing replaces the row (the version is when it was listed, so a late
-- redelivery of an older listing can't win). Small (~32k rows) and kept: names stay
-- after a market closes, for analysis of its history.
CREATE TABLE IF NOT EXISTS pm.outcomes
(
    id FixedString(32),
    asset_id String,
    market String,
    market_id String,
    outcome Nullable(String),
    outcome_index UInt8,
    question Nullable(String),
    event Nullable(String),
    group_title Nullable(String),
    slug Nullable(String),
    category LowCardinality(String),
    end_ts Nullable(Int64),
    listed_ts Int64,
    _inserted DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(listed_ts)
ORDER BY asset_id;

-- What analysis reads once the tables above have expired (ADR 0020): every token's book on
-- the hour, changed or not, with the price its market last traded at (in this token's terms;
-- last_trade_ts is NULL while that's still the listing's) and the token's trades since the row
-- before. Kept for good. `synced` is false when the token's connection was down on the
-- hour, so the book may have moved without us.
CREATE TABLE IF NOT EXISTS pm.liquidity_1h
(
    id String EPHEMERAL,
    market LowCardinality(String),
    asset_id LowCardinality(String),
    at Int64 CODEC(DoubleDelta, ZSTD(1)),
    time DateTime64(3, 'UTC') ALIAS fromUnixTimestamp64Milli(at),
    synced Bool CODEC(ZSTD(1)),
    bid Nullable(UInt32) CODEC(Delta, ZSTD(1)),
    bid_size Nullable(Float64) CODEC(ZSTD(1)),
    ask Nullable(UInt32) CODEC(Delta, ZSTD(1)),
    ask_size Nullable(Float64) CODEC(ZSTD(1)),
    bid_levels UInt16 CODEC(ZSTD(1)),
    ask_levels UInt16 CODEC(ZSTD(1)),
    mid Nullable(UInt32) CODEC(Delta, ZSTD(1)),
    spread Nullable(Int32) CODEC(ZSTD(1)),
    bid_depth_1c Nullable(Float64) CODEC(ZSTD(1)),
    ask_depth_1c Nullable(Float64) CODEC(ZSTD(1)),
    bid_depth_5c Nullable(Float64) CODEC(ZSTD(1)),
    ask_depth_5c Nullable(Float64) CODEC(ZSTD(1)),
    bid_depth_10c Nullable(Float64) CODEC(ZSTD(1)),
    ask_depth_10c Nullable(Float64) CODEC(ZSTD(1)),
    bid_notional_5c Nullable(Float64) CODEC(ZSTD(1)),
    ask_notional_5c Nullable(Float64) CODEC(ZSTD(1)),
    last_trade Nullable(UInt32) CODEC(Delta, ZSTD(1)),
    last_trade_ts Nullable(Int64) CODEC(Delta, ZSTD(1)),
    trades UInt32 CODEC(ZSTD(1)),
    volume Float64 CODEC(ZSTD(1)),
    volume_usd Float64 CODEC(ZSTD(1)),
    _inserted DateTime64(3, 'UTC') DEFAULT now64(3) CODEC(Delta, ZSTD(1))
)
ENGINE = ReplacingMergeTree(_inserted)
PARTITION BY toYYYYMM(fromUnixTimestamp64Milli(at))
ORDER BY (asset_id, at);

-- Each token's 15-minute book from 7, 6 and 3 days and 24 hours before its market's
-- scheduled end, kept for good: books_15m has them for 14 days. (Half of soccer's match
-- markets are listed less than 7 days before kickoff, so 7 days alone would miss them.)
CREATE TABLE IF NOT EXISTS pm.books_before_end
(
    asset_id LowCardinality(String),
    hours_before UInt16,
    at Int64 CODEC(ZSTD(1)),
    time DateTime64(3, 'UTC') ALIAS fromUnixTimestamp64Milli(at),
    end_ts Int64 CODEC(ZSTD(1)), -- the scheduled end it was picked for
    market LowCardinality(String),
    epoch LowCardinality(String),
    seq Nullable(UInt64) CODEC(ZSTD(1)),
    bids Array(Tuple(UInt32, Float64)) CODEC(ZSTD(3)),
    asks Array(Tuple(UInt32, Float64)) CODEC(ZSTD(3)),
    bid_levels UInt16 CODEC(ZSTD(1)),
    ask_levels UInt16 CODEC(ZSTD(1)),
    _inserted DateTime64(3, 'UTC') DEFAULT now64(3) CODEC(ZSTD(1))
)
ENGINE = ReplacingMergeTree(_inserted)
ORDER BY (asset_id, hours_before);

-- ClickHouse copies them itself, every hour: the books wanted by the current schedule that
-- aren't kept yet. Looking 14 days back means a missed run, or a market whose end moved,
-- is made up for by the next one (a later copy replaces the earlier).
CREATE MATERIALIZED VIEW IF NOT EXISTS pm.keep_books_before_end
REFRESH EVERY 1 HOUR OFFSET 20 MINUTE APPEND TO pm.books_before_end
AS
WITH wanted AS
(
    SELECT
        asset_id,
        toUInt16(hours) AS hours_before,
        end_ts,
        intDiv(end_ts - hours * 3600000, 900000) * 900000 AS at
    FROM (SELECT asset_id, assumeNotNull(end_ts) AS end_ts FROM pm.outcomes FINAL WHERE end_ts IS NOT NULL)
    ARRAY JOIN [168, 144, 72, 24] AS hours
    WHERE at BETWEEN toUnixTimestamp64Milli(now64(3)) - 14 * 86400000 AND toUnixTimestamp64Milli(now64(3))
        AND (asset_id, hours_before, at) NOT IN (SELECT asset_id, hours_before, at FROM pm.books_before_end FINAL)
)
SELECT
    w.asset_id AS asset_id,
    w.hours_before AS hours_before,
    w.at AS at,
    w.end_ts AS end_ts,
    b.market AS market,
    b.epoch AS epoch,
    b.seq AS seq,
    b.bids AS bids,
    b.asks AS asks,
    b.bid_levels AS bid_levels,
    b.ask_levels AS ask_levels
FROM wanted AS w
INNER JOIN
(
    SELECT * FROM pm.books_15m FINAL WHERE (asset_id, at) IN (SELECT asset_id, at FROM wanted)
) AS b ON b.asset_id = w.asset_id AND b.at = w.at;

-- For every resolved market: what each outcome's book looked like 7, 6 and 3 days and 24
-- hours before the scheduled end, and whether that outcome won. One row per outcome and
-- time, from tables that never expire. `shown` is the price Polymarket displays: the midpoint,
-- or the last trade when the spread is over 10 cents or a side is empty. Prices are
-- millionths of a dollar. NULLs mean the platform has no book from that time.
CREATE OR REPLACE VIEW pm.resolved_markets AS
WITH
    resolved AS
    (
        SELECT market, winning_asset_id, ts AS resolved_ts
        FROM pm.lifecycle FINAL
        WHERE kind = 'market_resolved'
    ),
    outcome_at AS
    (
        SELECT
            o.market AS market, o.asset_id AS asset_id, o.outcome AS outcome, o.question AS question,
            o.event AS event, o.group_title AS group_title, o.slug AS slug, o.category AS category,
            o.end_ts AS end_ts, r.resolved_ts AS resolved_ts, r.winning_asset_id AS winning_asset_id,
            hours_before,
            intDiv(o.end_ts - hours_before * 3600000, 3600000) * 3600000 AS hour
        FROM (SELECT * FROM pm.outcomes FINAL) AS o
        INNER JOIN resolved AS r ON r.market = o.market
        ARRAY JOIN [168, 144, 72, 24] AS hours_before
    )
SELECT
    t.market AS market, t.event AS event, t.question AS question, t.group_title AS group_title,
    t.slug AS slug, t.category AS category, t.asset_id AS asset_id, t.outcome AS outcome,
    t.asset_id = t.winning_asset_id AS won,
    fromUnixTimestamp64Milli(t.end_ts, 'UTC') AS ends,
    fromUnixTimestamp64Milli(t.resolved_ts, 'UTC') AS resolved,
    t.hours_before AS hours_before,
    l.time AS book_time, l.synced AS synced,
    l.mid AS mid, l.spread AS spread, l.last_trade AS last_trade,
    fromUnixTimestamp64Milli(l.last_trade_ts, 'UTC') AS last_trade_time,
    if(l.spread <= 100000, l.mid, l.last_trade) AS shown,
    l.bid AS bid, l.ask AS ask, l.bid_levels AS bid_levels, l.ask_levels AS ask_levels,
    l.bid_depth_1c AS bid_depth_1c, l.ask_depth_1c AS ask_depth_1c,
    l.bid_depth_5c AS bid_depth_5c, l.ask_depth_5c AS ask_depth_5c,
    l.bid_depth_10c AS bid_depth_10c, l.ask_depth_10c AS ask_depth_10c,
    l.bid_notional_5c AS bid_notional_5c, l.ask_notional_5c AS ask_notional_5c,
    l.trades AS trades, l.volume AS volume, l.volume_usd AS volume_usd,
    b.time AS levels_time, b.bids AS bids, b.asks AS asks
FROM outcome_at AS t
LEFT JOIN
(
    SELECT *, time FROM pm.liquidity_1h FINAL
    WHERE (asset_id, at) IN (SELECT asset_id, hour FROM outcome_at)
) AS l ON l.asset_id = t.asset_id AND l.at = t.hour
LEFT JOIN (SELECT *, time FROM pm.books_before_end FINAL) AS b
    ON b.asset_id = t.asset_id AND b.hours_before = t.hours_before
SETTINGS join_use_nulls = 1;
