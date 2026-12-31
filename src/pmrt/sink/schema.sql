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
-- are small and kept. A TTL or a column changes in two places: the CREATE, for a fresh database,
-- and an ALTER after it, for the live one (ClickHouse does nothing if it's already that).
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

-- What a market paid is its 'market_closed' row, from the listing (ADR 0029): `payouts` has what
-- a share of each outcome paid, in the order of assets_ids, and `volume_usd` what the market had
-- traded in all. Until 2026-12-25 there are results as announced on the market channel too
-- ('market_resolved'), which can be missed.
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
    payouts Array(UInt32),
    volume_usd Nullable(Float64),
    asset_id Nullable(String),
    old_tick_size Nullable(String),
    new_tick_size Nullable(String),
    _inserted DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(_inserted)
ORDER BY (kind, market, id);

ALTER TABLE pm.lifecycle ADD COLUMN IF NOT EXISTS payouts Array(UInt32) AFTER winning_outcome;
ALTER TABLE pm.lifecycle ADD COLUMN IF NOT EXISTS volume_usd Nullable(Float64) AFTER payouts;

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
    kind LowCardinality(Nullable(String)), -- what a market about a game asks: moneyline, totals, ...
    start_ts Nullable(Int64), -- when Polymarket listed it
    end_ts Nullable(Int64),
    listed_ts Int64,
    _inserted DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(listed_ts)
ORDER BY asset_id;

ALTER TABLE pm.outcomes ADD COLUMN IF NOT EXISTS kind LowCardinality(Nullable(String)) AFTER category;
ALTER TABLE pm.outcomes ADD COLUMN IF NOT EXISTS start_ts Nullable(Int64) AFTER kind;

-- The markets that the question is about (ADR 0035), each with its first outcome: soccer's totals,
-- spreads, team totals and first-half totals, and "Will X win on DATE?" to compare with. Basketball,
-- football and hockey call their totals and spreads the same. What makes a match soccer is that it has a
-- market on ending in a draw (the first project tells leagues apart in much the same way). Cricket has
-- those as well, and kinds of its own that say so.
--   match   the slug up to its date, the same for all of a match's markets
--   league  the first word of its event's slug
CREATE OR REPLACE VIEW pm.soccer_markets AS
WITH
    firsts AS
    (
        SELECT
            market, asset_id, outcome, category AS league, ifNull(kind, '') AS what, end_ts,
            extract(ifNull(slug, ''), '^(.+?-\\d{4}-\\d{2}-\\d{2})') AS match,
            what = 'moneyline' AND ifNull(question, '') ILIKE '%end in a draw%' AS draw
        FROM pm.outcomes FINAL WHERE outcome_index = 0
    )
SELECT market, asset_id, what AS kind, match, league, end_ts
FROM firsts
WHERE
    (
        what IN ('totals', 'spreads', 'soccer_team_totals', 'first_half_totals')
        OR (what = 'moneyline' AND outcome = 'Yes' AND NOT draw)
    )
    AND match IN (SELECT match FROM firsts WHERE draw AND match != '')
    AND league NOT IN (SELECT league FROM firsts WHERE what LIKE 'cricket%');

-- What analysis reads once the tables above have expired (ADR 0020): every token's book on
-- the hour, changed or not, with the price its market last traded at (in this token's terms;
-- last_trade_ts is NULL while that's still the listing's) and the token's trades since the row
-- before. Kept for good. `synced` is false when the token's connection was down on the
-- hour, so the book may have moved without us.
-- `history_price` is what Polymarket's own price history has: the middle of the best bid and ask, with
-- an empty side as 0 or $1. `full_spread` is measured the same way (ADR 0034). They cost no storage.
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
    history_price Nullable(UInt32)
        ALIAS if(bid IS NULL AND ask IS NULL, NULL, intDiv(ifNull(bid, 0) + ifNull(ask, 1000000), 2)),
    full_spread Nullable(UInt32) ALIAS ifNull(ask, 1000000) - ifNull(bid, 0),
    _inserted DateTime64(3, 'UTC') DEFAULT now64(3) CODEC(Delta, ZSTD(1))
)
ENGINE = ReplacingMergeTree(_inserted)
PARTITION BY toYYYYMM(fromUnixTimestamp64Milli(at))
ORDER BY (asset_id, at);

ALTER TABLE pm.liquidity_1h ADD COLUMN IF NOT EXISTS history_price Nullable(UInt32)
    ALIAS if(bid IS NULL AND ask IS NULL, NULL, intDiv(ifNull(bid, 0) + ifNull(ask, 1000000), 2)) AFTER volume_usd;
ALTER TABLE pm.liquidity_1h ADD COLUMN IF NOT EXISTS full_spread Nullable(UInt32)
    ALIAS ifNull(ask, 1000000) - ifNull(bid, 0) AFTER history_price;

-- What each lane's capture received, one row a minute, by receive time (ADR 0022). A minute
-- with no row had no frames. books_unsynced: books whose connection had closed and not sent
-- a new snapshot yet, at the end of the minute. If a minute is written twice (the normalizer
-- stopped during it), the row with more frames is the complete one.
CREATE TABLE IF NOT EXISTS pm.coverage_1m
(
    id String EPHEMERAL,
    lane UInt8,
    minute Int64 CODEC(DoubleDelta, ZSTD(1)),
    time DateTime64(3, 'UTC') ALIAS fromUnixTimestamp64Milli(minute),
    frames UInt32 CODEC(ZSTD(1)),
    updates UInt32 CODEC(ZSTD(1)),
    updates_late UInt32 CODEC(ZSTD(1)),
    books UInt32 CODEC(ZSTD(1)),
    books_unsynced UInt32 CODEC(ZSTD(1)),
    connections UInt16 CODEC(ZSTD(1)), -- 0 in rows from before they were counted here
    _inserted DateTime64(3, 'UTC') DEFAULT now64(3) CODEC(ZSTD(1))
)
ENGINE = ReplacingMergeTree(frames)
ORDER BY (lane, minute);

ALTER TABLE pm.coverage_1m
    ADD COLUMN IF NOT EXISTS updates UInt32 CODEC(ZSTD(1)) AFTER frames,
    ADD COLUMN IF NOT EXISTS updates_late UInt32 CODEC(ZSTD(1)) AFTER updates,
    ADD COLUMN IF NOT EXISTS connections UInt16 CODEC(ZSTD(1)) AFTER books_unsynced;

-- What each lane received and stored on each day (UTC), counted while the tables still have it: the
-- frames, the gaps that began on it (pm.gaps has each one), and the rows each table holds for the
-- lane's markets. How much of the day was lost is in pm.lost_time. minutes_streaming (with at least
-- one frame) and unsynced_share (of all books, how many were out of date at the end of a minute) said
-- it before, and said too little: a restart of 110 seconds left no trace in either.
CREATE TABLE IF NOT EXISTS pm.coverage_daily
(
    day Date,
    lane UInt8,
    minutes_streaming UInt16,
    frames UInt64,
    gaps UInt32,
    gap_seconds Float64,
    unsynced_share Float64,
    tob_rows UInt64,
    trades_rows UInt64,
    depth_1m_rows UInt64,
    books_15m_rows UInt64,
    liquidity_1h_rows UInt64,
    _counted DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(_counted)
ORDER BY (day, lane);

-- ClickHouse counts today and yesterday again every hour, on one thread so that it doesn't
-- hold up the pipeline: it goes over every row of two days. A market's lane is the CRC-32
-- of its id modulo the lanes that ran that day (src/pmrt/lanes.py).
CREATE MATERIALIZED VIEW IF NOT EXISTS pm.count_coverage
REFRESH EVERY 1 HOUR OFFSET 35 MINUTE APPEND TO pm.coverage_daily
AS
WITH
    (toUnixTimestamp(toStartOfDay(now('UTC'))) - 86400) * 1000 AS since,
    minutes AS
    (
        SELECT
            toDate(fromUnixTimestamp64Milli(m.minute, 'UTC')) AS day,
            m.lane AS lane,
            count() AS minutes_streaming,
            sum(m.frames) AS frames,
            sum(m.books_unsynced) / greatest(sum(m.books), 1) AS unsynced_share
        FROM pm.coverage_1m AS m FINAL
        WHERE m.minute >= since AND m.frames > 0
        GROUP BY day, lane
    ),
    closed AS
    (
        SELECT
            toDate(fromUnixTimestamp64Nano(assumeNotNull(from_ns), 'UTC')) AS day,
            toUInt8OrZero(extract(assumeNotNull(conn), '^l([0-9]+)c')) AS lane,
            count() AS gaps,
            sum(assumeNotNull(seconds)) AS gap_seconds
        FROM pm.gaps FINAL
        WHERE kind = 'session' AND from_ns >= since * 1000000
        GROUP BY day, lane
    ),
    counted AS
    (
        SELECT toDate(fromUnixTimestamp64Milli(ts, 'UTC')) AS day, toString(asset_id) AS asset, 'tob' AS stored, count() AS n
        FROM pm.tob WHERE ts >= since GROUP BY day, asset
        UNION ALL
        SELECT toDate(fromUnixTimestamp64Milli(ts, 'UTC')) AS day, toString(asset_id) AS asset, 'trades' AS stored, count() AS n
        FROM pm.trades WHERE ts >= since GROUP BY day, asset
        UNION ALL
        SELECT toDate(fromUnixTimestamp64Milli(minute, 'UTC')) AS day, toString(asset_id) AS asset, 'depth_1m' AS stored, count() AS n
        FROM pm.depth_1m WHERE minute >= since GROUP BY day, asset
        UNION ALL
        SELECT toDate(fromUnixTimestamp64Milli(at, 'UTC')) AS day, toString(asset_id) AS asset, 'books_15m' AS stored, count() AS n
        FROM pm.books_15m WHERE at >= since GROUP BY day, asset
        UNION ALL
        SELECT toDate(fromUnixTimestamp64Milli(at, 'UTC')) AS day, toString(asset_id) AS asset, 'liquidity_1h' AS stored, count() AS n
        FROM pm.liquidity_1h WHERE at >= since GROUP BY day, asset
    ),
    rows AS
    (
        SELECT
            c.day AS day,
            toUInt8(CRC32(o.market_id) % l.lanes) AS lane,
            sumMap(map(c.stored, c.n)) AS n
        FROM counted AS c
        INNER JOIN (SELECT asset_id, market_id FROM pm.outcomes FINAL) AS o ON o.asset_id = c.asset
        INNER JOIN (SELECT day, max(lane) + 1 AS lanes FROM minutes GROUP BY day) AS l ON l.day = c.day
        GROUP BY day, lane
    )
SELECT
    m.day AS day,
    m.lane AS lane,
    m.minutes_streaming AS minutes_streaming,
    m.frames AS frames,
    c.gaps AS gaps,
    c.gap_seconds AS gap_seconds,
    m.unsynced_share AS unsynced_share,
    r.n['tob'] AS tob_rows,
    r.n['trades'] AS trades_rows,
    r.n['depth_1m'] AS depth_1m_rows,
    r.n['books_15m'] AS books_15m_rows,
    r.n['liquidity_1h'] AS liquidity_1h_rows,
    now() AS _counted
FROM minutes AS m
LEFT JOIN closed AS c ON c.day = m.day AND c.lane = m.lane
LEFT JOIN rows AS r ON r.day = m.day AND r.lane = m.lane
SETTINGS max_threads = 1;

-- How much of each day (UTC) each lane lost: what to check before trusting a time window. Counted
-- from pm.gaps, which has every time a connection was cut, from the last thing it received until it was
-- subscribed again. A view, so when the way to count changes, so does every day there has been.
--   seconds       of the day, since the lane's first minute and until now
--   connections   how many it had, on average
--   seconds_lost  on all its connections together
--   out_of_date   those, as a share of all the seconds of all connections: for how much of the day
--                 a book wasn't followed, on average
--   seconds_down  with every connection down at once, so the lane got nothing
--   cut_behind    connections cut because they had fallen so far behind that the answer to a PING was
--                 stuck in line behind old data
--   late          the share of price changes that came over 5 seconds after Polymarket's own time
CREATE OR REPLACE VIEW pm.lost_time AS
WITH
    -- What only Prometheus counted, for 15 days, until pm.coverage_1m had it
    CAST([
        ('2026-12-23', 0, 33.9, 32, 0.03582), ('2026-12-23', 1, 34.2, 33, 0.02664),
        ('2026-12-24', 0, 34.9, 34, 0.05297), ('2026-12-24', 1, 35.0, 35, 0.05811),
        ('2026-12-25', 0, 35.0, 35, 0.00537), ('2026-12-25', 1, 35.0, 35, 0.00717),
        ('2026-12-26', 0, 35.3, 35, 0.00551), ('2026-12-26', 1, 35.8, 35, 0.00494),
        ('2026-12-27', 0, 36.0, 36, 0.02342), ('2026-12-27', 1, 37.0, 37, 0.01853),
        ('2026-12-28', 0, 38.3, 36, 0.00401), ('2026-12-28', 1, 39.2, 37, 0.00179),
        ('2026-12-29', 0, 52.6, 52, 0.06694), ('2026-12-29', 1, 53.1, 52, 0.06253)
    ], 'Array(Tuple(day Date, lane UInt8, connections Float64, fewest UInt16, late Float64))') AS from_prometheus,
    minutes AS (SELECT * FROM pm.coverage_1m FINAL WHERE frames > 0),
    days AS
    (
        SELECT
            toDate(fromUnixTimestamp64Milli(m.minute, 'UTC')) AS day,
            m.lane AS lane,
            greatest(toInt64(day) * 86400000, any(f.first)) AS since,
            least((toInt64(day) + 1) * 86400000, toUnixTimestamp64Milli(now64(3))) AS until,
            avgIf(m.connections, m.connections > 0) AS counted,
            minIf(m.connections, m.connections > 0) AS counted_least,
            sum(m.updates_late) / nullIf(sum(m.updates), 0) AS counted_late,
            arrayFirst(d -> d.day = day AND d.lane = lane, from_prometheus) AS known,
            if(known.connections > 0, known.connections, counted) AS connections,
            if(known.connections > 0, known.fewest, counted_least) AS fewest,
            if(known.connections > 0, known.late, counted_late) AS late
        FROM minutes AS m
        INNER JOIN (SELECT lane, min(minute) AS first FROM minutes GROUP BY lane) AS f ON f.lane = m.lane
        GROUP BY day, lane
    ),
    cut AS -- each gap, once for every day it's a part of
    (
        SELECT
            d.day AS day, d.lane AS lane, d.fewest AS fewest,
            greatest(g.closed, d.since) AS first, least(g.back, d.until) AS last,
            g.behind AND g.closed >= d.since AS counts_as_behind
        FROM
        (
            SELECT
                toUInt8OrZero(extract(assumeNotNull(conn), '^l([0-9]+)c')) AS lane,
                intDiv(assumeNotNull(from_ns), 1000000) AS closed,
                intDiv(assumeNotNull(to_ns), 1000000) AS back,
                ifNull(reason, '') LIKE '%but other frames%' AS behind,
                toDate(arrayJoin(range(toUInt32(intDiv(closed, 86400000)), toUInt32(intDiv(back, 86400000)) + 1))) AS day
            FROM pm.gaps FINAL WHERE kind = 'session'
        ) AS g
        INNER JOIN days AS d ON d.day = g.day AND d.lane = g.lane
        WHERE last > first
    ),
    lost AS
    (
        SELECT day, lane, sum(last - first) / 1000 AS seconds_lost, countIf(counts_as_behind) AS cut_behind
        FROM cut GROUP BY day, lane
    ),
    down AS -- a sweep over when each gap began and ended
    (
        SELECT day, lane, sumIf(next - at, down >= greatest(fewest, 1)) / 1000 AS seconds_down
        FROM
        (
            SELECT
                day, lane, fewest, at,
                sum(step) OVER (PARTITION BY day, lane ORDER BY at ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS down,
                leadInFrame(at, 1, at) OVER (PARTITION BY day, lane ORDER BY at ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS next
            FROM
            (
                SELECT day, lane, any(fewest) AS fewest, edge.1 AS at, sum(edge.2) AS step
                FROM cut ARRAY JOIN [(first, 1), (last, -1)] AS edge
                GROUP BY day, lane, at
            )
        )
        GROUP BY day, lane
    )
SELECT
    d.day AS day,
    d.lane AS lane,
    (d.until - d.since) / 1000 AS seconds,
    d.connections AS connections,
    l.seconds_lost AS seconds_lost,
    seconds_lost / (connections * seconds) AS out_of_date,
    w.seconds_down AS seconds_down,
    l.cut_behind AS cut_behind,
    d.late AS late
FROM days AS d
LEFT JOIN lost AS l ON l.day = d.day AND l.lane = d.lane
LEFT JOIN down AS w ON w.day = d.day AND w.lane = d.lane;

-- Each token's 15-minute book from 7, 6 and 3 days and 24 hours before its market's
-- scheduled end, kept for good: books_15m has them for 14 days. (Most of soccer's match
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

-- The ones to copy now: the books wanted by the current schedule that aren't kept yet. Looking
-- 14 days back means a missed run, or a market whose end moved, is made up for by the next one
-- (a later copy replaces the earlier). Most of what's wanted has no book, because the market
-- wasn't listed yet. So it first looks which ones there are, by their keys alone: the levels
-- are most of the table, and reading all of those costs more (ADR 0020).
CREATE OR REPLACE VIEW pm.books_to_keep AS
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
),
there AS
(
    SELECT asset_id, at FROM pm.books_15m WHERE (asset_id, at) IN (SELECT asset_id, at FROM wanted)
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
    SELECT * FROM pm.books_15m FINAL WHERE (asset_id, at) IN (SELECT asset_id, at FROM there)
) AS b ON b.asset_id = w.asset_id AND b.at = w.at;

-- ClickHouse copies them itself, every hour, on one thread so that it doesn't hold up the
-- pipeline. The ALTER is for a view from before pm.books_to_keep, which had the query itself.
CREATE MATERIALIZED VIEW IF NOT EXISTS pm.keep_books_before_end
REFRESH EVERY 1 HOUR OFFSET 20 MINUTE APPEND TO pm.books_before_end
AS SELECT * FROM pm.books_to_keep SETTINGS max_threads = 1;

ALTER TABLE pm.keep_books_before_end MODIFY QUERY SELECT * FROM pm.books_to_keep SETTINGS max_threads = 1;

-- For every resolved market: what each outcome's book looked like 7, 6 and 3 days and 24
-- hours before the scheduled end, and whether that outcome won. One row per outcome and
-- time, from tables that never expire. Prices are millionths of a dollar. NULLs mean the
-- platform has no book from that time.
--   history_price  the price in Polymarket's own history, which my first project's forecasts are
--                  made of: the middle of the best bid and ask, with an empty side as 0 or $1. With
--                  both sides empty it keeps its last price (ADR 0034). full_spread goes with it.
--   shown          the price Polymarket's site shows: the middle, or the last trade when the spread
--                  is over 10 cents or a side is empty.
--   payout, won    what a share of the outcome paid in the end. `won` is NULL if that was neither
--                  everything nor nothing: a match that was called off pays each side what it last
--                  traded at.
--   match          the slug up to its date, the same for all of a match's markets.
--   hours_listed   how long Polymarket had listed the market by then.
CREATE OR REPLACE VIEW pm.resolved_markets AS
WITH
    resolved AS -- what the listing says it paid, or else who won as announced
    (
        SELECT
            market,
            anyIf(mapFromArrays(assets_ids, payouts), kind = 'market_closed') AS paid,
            anyIf(volume_usd, kind = 'market_closed') AS traded_usd,
            anyIf(winning_asset_id, kind = 'market_resolved') AS announced,
            coalesce(anyIf(ts, kind = 'market_closed'), anyIf(ts, kind = 'market_resolved')) AS resolved_ts
        FROM pm.lifecycle FINAL
        WHERE kind IN ('market_closed', 'market_resolved')
        GROUP BY market
    ),
    outcome_at AS
    (
        SELECT
            o.market AS market, o.asset_id AS asset_id, o.outcome AS outcome, o.outcome_index AS outcome_index,
            o.question AS question, o.event AS event, o.group_title AS group_title, o.slug AS slug,
            o.category AS category, o.kind AS kind, o.start_ts AS start_ts,
            o.end_ts AS end_ts, r.resolved_ts AS resolved_ts, r.traded_usd AS traded_usd,
            multiIf(
                mapContains(r.paid, o.asset_id), r.paid[o.asset_id],
                r.announced IS NULL, NULL,
                o.asset_id = r.announced, 1000000, 0
            ) AS payout,
            hours_before,
            intDiv(o.end_ts - hours_before * 3600000, 3600000) * 3600000 AS hour
        FROM (SELECT * FROM pm.outcomes FINAL) AS o
        INNER JOIN resolved AS r ON r.market = o.market
        ARRAY JOIN [168, 144, 72, 24] AS hours_before
    ),
    emptied AS -- the books among them with nobody on either side, which are few
    (
        SELECT asset_id, at FROM pm.liquidity_1h FINAL
        WHERE (asset_id, at) IN (SELECT asset_id, hour FROM outcome_at) AND bid IS NULL AND ask IS NULL
    ),
    last_price AS -- and the last price each of those had
    (
        SELECT e.asset_id AS asset_id, e.at AS at, argMax(p.history_price, p.at) AS price
        FROM emptied AS e
        INNER JOIN
        (
            SELECT asset_id, at, history_price FROM pm.liquidity_1h
            WHERE asset_id IN (SELECT asset_id FROM emptied) AND history_price IS NOT NULL
        ) AS p ON p.asset_id = e.asset_id
        WHERE p.at < e.at
        GROUP BY asset_id, at
    )
SELECT
    t.market AS market, t.event AS event, t.question AS question, t.group_title AS group_title,
    t.slug AS slug, nullIf(extract(t.slug, '^(.+?-\\d{4}-\\d{2}-\\d{2})'), '') AS match, t.category AS category, t.kind AS kind,
    t.asset_id AS asset_id, t.outcome AS outcome, t.outcome_index AS outcome_index,
    multiIf(t.payout = 1000000, true, t.payout = 0, false, NULL) AS won, t.payout AS payout,
    t.traded_usd AS market_volume_usd,
    fromUnixTimestamp64Milli(t.end_ts, 'UTC') AS ends,
    fromUnixTimestamp64Milli(t.resolved_ts, 'UTC') AS resolved,
    t.hours_before AS hours_before,
    l.time AS book_time, round((l.at - t.start_ts) / 3600000, 1) AS hours_listed, l.synced AS synced,
    if(l.bid IS NULL AND l.ask IS NULL, p.price, l.history_price) AS history_price, l.full_spread AS full_spread,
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
    SELECT *, time, history_price, full_spread FROM pm.liquidity_1h FINAL
    WHERE (asset_id, at) IN (SELECT asset_id, hour FROM outcome_at)
) AS l ON l.asset_id = t.asset_id AND l.at = t.hour
LEFT JOIN last_price AS p ON p.asset_id = t.asset_id AND p.at = t.hour
LEFT JOIN (SELECT *, time FROM pm.books_before_end FINAL) AS b
    ON b.asset_id = t.asset_id AND b.hours_before = t.hours_before
SETTINGS join_use_nulls = 1;
