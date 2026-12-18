-- Tables for the derived topics. Each takes the topic's JSON rows as they are
-- (FORMAT JSONEachRow), so the sink never reshapes a row. The sink applies this file
-- when it starts; every statement is idempotent (IF NOT EXISTS).
--
-- Times arrive as milliseconds (ts, minute, at) and get a DateTime64 column next to
-- them. Prices are integer millionths. ReplacingMergeTree keeps the newest copy of
-- each sorting key (_inserted is the version), so a replayed or redelivered row is
-- stored once, and a late correction to a minute's depth row replaces the early one.
-- Read with FINAL (or argMax) for exact counts before background merges finish.

CREATE DATABASE IF NOT EXISTS pm;

CREATE TABLE IF NOT EXISTS pm.trades
(
    id FixedString(32),
    market LowCardinality(String),
    asset_id LowCardinality(String),
    ts Int64 CODEC(DoubleDelta, ZSTD(1)),
    time DateTime64(3, 'UTC') MATERIALIZED fromUnixTimestamp64Milli(ts),
    price Nullable(UInt32),
    size Nullable(Float64),
    side LowCardinality(Nullable(String)),
    fee_rate_bps Nullable(String),
    tx_hash Nullable(String),
    _inserted DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(_inserted)
PARTITION BY toYYYYMM(time)
ORDER BY (asset_id, time, id);

CREATE TABLE IF NOT EXISTS pm.tob
(
    id FixedString(32),
    market LowCardinality(String),
    asset_id LowCardinality(String),
    ts Int64 CODEC(DoubleDelta, ZSTD(1)),
    time DateTime64(3, 'UTC') MATERIALIZED fromUnixTimestamp64Milli(ts),
    epoch LowCardinality(String),
    seq Nullable(UInt64),
    bid Nullable(UInt32),
    bid_size Nullable(Float64),
    ask Nullable(UInt32),
    ask_size Nullable(Float64),
    _inserted DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(_inserted)
PARTITION BY toYYYYMMDD(time)
ORDER BY (asset_id, time, id)
TTL toDateTime(time) + INTERVAL 30 DAY DELETE;

CREATE TABLE IF NOT EXISTS pm.depth_1m
(
    id FixedString(32),
    market LowCardinality(String),
    asset_id LowCardinality(String),
    minute Int64 CODEC(DoubleDelta, ZSTD(1)),
    time DateTime64(3, 'UTC') MATERIALIZED fromUnixTimestamp64Milli(minute),
    bid Nullable(UInt32),
    bid_size Nullable(Float64),
    ask Nullable(UInt32),
    ask_size Nullable(Float64),
    bid_levels UInt16,
    ask_levels UInt16,
    mid Nullable(UInt32),
    spread Nullable(Int32),
    bid_depth_1c Nullable(Float64),
    ask_depth_1c Nullable(Float64),
    bid_depth_5c Nullable(Float64),
    ask_depth_5c Nullable(Float64),
    bid_depth_10c Nullable(Float64),
    ask_depth_10c Nullable(Float64),
    bid_notional_5c Nullable(Float64),
    ask_notional_5c Nullable(Float64),
    _inserted DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(_inserted)
PARTITION BY toYYYYMM(time)
ORDER BY (asset_id, minute)
TTL toDateTime(time) + INTERVAL 180 DAY DELETE;

CREATE TABLE IF NOT EXISTS pm.books_15m
(
    id FixedString(32),
    market LowCardinality(String),
    asset_id LowCardinality(String),
    at Int64 CODEC(DoubleDelta, ZSTD(1)),
    time DateTime64(3, 'UTC') MATERIALIZED fromUnixTimestamp64Milli(at),
    epoch LowCardinality(String),
    seq Nullable(UInt64),
    bids Array(Tuple(UInt32, Float64)),
    asks Array(Tuple(UInt32, Float64)),
    bid_levels UInt16,
    ask_levels UInt16,
    _inserted DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(_inserted)
PARTITION BY toYYYYMM(time)
ORDER BY (asset_id, at)
TTL toDateTime(time) + INTERVAL 90 DAY DELETE;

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
