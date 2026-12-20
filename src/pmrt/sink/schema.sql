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
-- Retention is sized for one 200 GB disk (measured in a 19-minute chaos run, merged
-- parts, ~16k raw records a second): top of book ~2.2 GB a day, kept 21 days; per-
-- minute depth ~0.9 GB a day, 60 days; 15-minute books ~0.8 GB a day, 14 days; trades,
-- gaps and lifecycle events are small and kept. About 110 GB at that rate.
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
TTL toDateTime(fromUnixTimestamp64Milli(minute)) + INTERVAL 60 DAY DELETE;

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
