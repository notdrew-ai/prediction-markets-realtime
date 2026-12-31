#!/usr/bin/env python3
"""Grafana dashboards as code: writes docker/monitoring/grafana/dashboards/*.json.

Panels are described below in a few lines each; this script expands them into Grafana's
JSON, the same every time, so a dashboard change is a reviewed diff. CI runs it with
--check, which fails if the committed JSON isn't what the script produces.

    uv run python scripts/dashboards.py          # write the JSON
    uv run python scripts/dashboards.py --check  # CI: is the committed JSON current?
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

OUT = Path(__file__).resolve().parent.parent / "docker/monitoring/grafana/dashboards"
DATASOURCE = {"type": "prometheus", "uid": "prometheus"}
CLICKHOUSE = {"type": "grafana-clickhouse-datasource", "uid": "clickhouse"}
CLICKHOUSE_PLUGIN = "4.22.1"  # the version compose.yaml installs (GF_PLUGINS_PREINSTALL_SYNC)


@dataclass
class Q:
    expr: str
    legend: str = ""


@dataclass
class SQL:
    """A ClickHouse query: a time series (time, [label,] value) or, with table, rows as they are."""

    sql: str
    table: bool = False


@dataclass
class Panel:
    title: str
    queries: list[Q] | list[SQL]
    description: str = ""
    unit: str = "short"
    kind: str = "timeseries"  # or "stat" or "table"
    width: int = 8
    height: int = 8
    min: float | None = 0
    thresholds: list[tuple[float | None, str]] = field(default_factory=lambda: [(None, "green")])
    max: float | None = None
    decimals: int | None = None
    bars: bool = False  # a time series drawn as bars, stacked when there are several
    display_name: str = ""  # e.g. ${__field.labels.outcome}: a series per value of that column
    min_interval: str = ""  # the smallest time bucket the panel asks for
    columns: dict[str, dict[str, Any]] = field(default_factory=dict)  # per column: {property: value}
    datasource: dict[str, str] | None = None  # if it isn't its dashboard's


@dataclass
class Row:
    title: str
    panels: list[Panel]


OVERVIEW = [
    Row(
        "Now",
        [
            Panel(
                "Frames in",
                [Q("pmrt:capture_frames:rate1m")],
                "WebSocket frames per second from Polymarket",
                "mps",
                "stat",
                4,
                4,
            ),
            Panel(
                "Connections open",
                [Q("sum(pmrt_capture_connections_open)")],
                "Capture's WebSocket connections open now",
                kind="stat",
                width=4,
                height=4,
            ),
            Panel(
                "Normalizer behind",
                [Q("pmrt:normalizer_behind:seconds")],
                "Capture's receive time of the newest record processed, up to now",
                "s",
                "stat",
                4,
                4,
                thresholds=[(None, "green"), (30, "yellow"), (120, "red")],
            ),
            Panel(
                "Rows stored",
                [Q("sum(pmrt:sink_rows:rate1m)")],
                "Rows the sink stored in ClickHouse per second",
                "rowsps",
                "stat",
                4,
                4,
            ),
            Panel(
                "Alerts firing",
                [Q('count(ALERTS{alertstate="firing", alertname!="Watchdog"}) or vector(0)')],
                "Alerts firing now (the always-on Watchdog left out)",
                kind="stat",
                width=4,
                height=4,
                thresholds=[(None, "green"), (1, "red")],
            ),
            Panel(
                "Disk used",
                [Q("max(pmrt:disk_used:ratio)")],
                "The host's root disk; alerts at 70% and 85%",
                "percentunit",
                "stat",
                4,
                4,
                thresholds=[(None, "green"), (0.7, "yellow"), (0.85, "red")],
            ),
        ],
    ),
    Row(
        "Capture",
        [
            Panel(
                "Frames and bytes in",
                [
                    Q("pmrt:capture_frames:rate1m", "frames/s"),
                    Q("sum(rate(pmrt_capture_bytes_total[1m])) / 1000", "kB/s"),
                ],
                "From Polymarket's market channel, all connections",
            ),
            Panel(
                "Connections",
                [
                    Q("sum(pmrt_capture_connections)", "planned"),
                    Q("sum(pmrt_capture_connections_open)", "open"),
                ],
                "Each connection carries up to 494 tokens, markets kept whole",
            ),
            Panel(
                "Closes by reason",
                [Q("sum by (reason) (increase(pmrt_capture_closes_total[5m]))", "{{reason}}")],
                "Sessions closed in each 5 minutes; every close records a gap",
            ),
            Panel(
                "Receive to broker",
                [
                    Q("pmrt:capture_delivery_seconds:p50", "p50"),
                    Q("pmrt:capture_delivery_seconds:p99", "p99"),
                ],
                "From receiving a frame to Redpanda acknowledging it (1 record in 16 sampled)",
                "s",
            ),
            Panel(
                "Overflow and drops",
                [
                    Q('pmrt_capture_sink{stat="overflow_bytes"}', "overflow bytes"),
                    Q('pmrt_capture_sink{stat="dropped"}', "dropped records"),
                ],
                "Records held in memory while the broker is slow; drops are data lost",
            ),
            Panel(
                "Tokens subscribed",
                [Q("sum(pmrt_capture_tokens)", "tokens")],
                "Outcome tokens of markets with $1k+ lifetime volume",
            ),
        ],
    ),
    Row(
        "Normalizer",
        [
            Panel(
                "Records in and processed",
                [
                    Q("pmrt:capture_frames:rate1m", "captured"),
                    Q("pmrt:normalizer_records:rate1m", "processed"),
                ],
                "Processed keeps up with captured when the lines overlap",
                "recps",
            ),
            Panel(
                "Behind capture",
                [
                    Q("pmrt:normalizer_behind:seconds", "newest record processed"),
                    Q("pmrt:normalizer_receive_to_processed_seconds:p99", "p99 receive to processed"),
                    Q(
                        "pmrt:normalizer_receive_to_delivered_seconds:p99",
                        "p99 receive to its rows delivered",
                    ),
                ],
                "Seconds between capture receiving a record and the normalizer processing it, and until "
                "the broker has every row made of that second's records",
                "s",
            ),
            Panel(
                "Source lag",
                [
                    Q("pmrt:source_lag_seconds:p50", "p50"),
                    Q("pmrt:source_lag_seconds:p99", "p99"),
                ],
                "Polymarket's own timestamp on each price change to capture receiving it",
                "s",
            ),
            Panel(
                "Rows published by kind",
                [Q("pmrt:normalizer_rows:rate1m", "{{kind}}")],
                "Derived rows per second, by topic",
                "rowsps",
            ),
            Panel(
                "Books",
                [
                    Q("sum(pmrt_normalizer_books)", "in memory"),
                    Q("sum(pmrt_normalizer_books_unsynced)", "waiting for a snapshot"),
                    Q("sum(increase(pmrt_normalizer_books_evicted_total[1h]))", "dropped in the last hour"),
                ],
                "One book per subscribed outcome token; a closed market's books are dropped",
            ),
            Panel(
                "Gaps and missed updates",
                [
                    Q('sum(increase(pmrt_normalizer_rows_total{kind="gap"}[5m]))', "gaps recorded"),
                    Q("sum(increase(pmrt_normalizer_seq_missing_updates_total[5m]))", "updates missed (seq)"),
                ],
                "In each 5 minutes; a gap is a span a book may be missing updates",
            ),
            Panel(
                "Books agree with Polymarket",
                [
                    Q(
                        'sum(rate(pmrt_normalizer_book_checks_total{source="message", state="synced",'
                        ' outcome="match"}[10m])) / sum(rate(pmrt_normalizer_book_checks_total'
                        '{source="message", state="synced"}[10m]))',
                        "match",
                    )
                ],
                "Rebuilt best prices equal to the ones Polymarket sends with each change",
                "percentunit",
                min=None,
            ),
            Panel(
                "Checkpoint",
                [
                    Q("time() - pmrt_normalizer_checkpoint_last_saved_timestamp_seconds", "age (s)"),
                    Q("pmrt_normalizer_checkpoint_last_save_seconds", "last save took (s)"),
                    Q("pmrt_normalizer_checkpoint_last_pause_seconds", "processing paused (s)"),
                ],
                "A restart resumes from the last checkpoint instead of replaying 6 hours",
                "s",
            ),
            Panel(
                "Checkpoint size",
                [Q("pmrt_normalizer_checkpoint_last_bytes", "bytes")],
                "Every book and the per-token progress, gzip level 1",
                "bytes",
            ),
            Panel(
                "Dead letters",
                [
                    Q("sum(increase(pmrt_normalizer_dead_letters_total[15m]))", "normalizer"),
                    Q("sum(increase(pmrt_sink_dead_letters_total[15m]))", "sink"),
                ],
                "Messages set aside for a person to look at, in each 15 minutes",
            ),
        ],
    ),
    Row(
        "Sink and ClickHouse",
        [
            Panel(
                "Rows stored by table",
                [Q("pmrt:sink_rows:rate1m", "{{table}}")],
                "Rows per second the sink inserted",
                "rowsps",
            ),
            Panel(
                "Insert time and failures",
                [
                    Q(
                        "rate(pmrt_sink_insert_seconds_sum[5m]) / rate(pmrt_sink_insert_seconds_count[5m])",
                        "mean insert (s)",
                    ),
                    Q("pmrt_sink_insert_failing", "failing (1 = yes)"),
                ],
                "A failing insert is retried with backoff until it succeeds",
                "s",
            ),
            Panel(
                "Consumer lag",
                [Q("pmrt:consumer_lag:records", "{{redpanda_group}}")],
                "Messages each consumer group still has to read (from Redpanda). In the raw topic each one "
                "holds what capture read in 10 ms",
            ),
            Panel(
                "ClickHouse parts",
                [Q("ClickHouseAsyncMetrics_MaxPartCountForPartition", "most parts in a partition")],
                "Inserts slow down past 1,000 and fail past 3,000; the alert is at 300",
            ),
            Panel(
                "ClickHouse inserted rows",
                [Q("rate(ClickHouseProfileEvents_InsertedRows[1m])", "rows/s")],
                "As ClickHouse counts them",
                "rowsps",
            ),
            Panel(
                "ClickHouse memory",
                [Q("ClickHouseMetrics_MemoryTracking", "tracked")],
                "Capped at 35% of the host's memory (docker/clickhouse/low-memory.xml)",
                "bytes",
            ),
        ],
    ),
    Row(
        "Completeness",
        [
            Panel(
                "By day and lane",
                [
                    SQL(
                        """
SELECT
    l.day AS Day,
    l.lane AS Lane,
    l.out_of_date AS `Books out of date`,
    l.seconds_down AS `Seconds with nothing`,
    c.gaps AS `Connections cut`,
    l.cut_behind AS `Cut for being behind`,
    l.late AS `Updates over 5 s late`,
    c.frames AS Frames,
    c.tob_rows AS `Top of book`,
    c.trades_rows AS Trades,
    c.depth_1m_rows AS `Depth, 1 min`,
    c.books_15m_rows AS `Books, 15 min`,
    c.liquidity_1h_rows AS `Liquidity, 1 h`
FROM pm.lost_time AS l
LEFT JOIN (SELECT * FROM pm.coverage_daily FINAL) AS c ON c.day = l.day AND c.lane = l.lane
ORDER BY Day DESC, Lane
LIMIT 28
""",
                        table=True,
                    )
                ],
                "Each day (UTC). Books out of date: for how much of it a book wasn't followed, on average "
                "(the seconds connections were cut, of all that they had). Seconds with nothing: every "
                "connection was down at once. Then the rows stored in each table, counted again every hour",
                kind="table",
                width=24,
                height=9,
                columns={
                    "Lane": {"custom.width": 60},
                    "Books out of date": {"unit": "percentunit", "decimals": 3},
                    "Seconds with nothing": {"decimals": 0},
                    "Updates over 5 s late": {"unit": "percentunit", "decimals": 2},
                },
                datasource=CLICKHOUSE,
            ),
        ],
    ),
    Row(
        "Host",
        [
            Panel(
                "CPU cores used",
                [
                    Q('pmrt:process_cpu:cores{job=~"capture|normalizer"}', "{{job}} lane {{lane}}"),
                    Q('pmrt:process_cpu:cores{job="sink"}', "sink"),
                    Q('sum(rate(node_cpu_seconds_total{mode!="idle"}[1m]))', "host (all)"),
                ],
                "The Python services from their own metrics, capture and the normalizer per lane (each "
                "is one process: one core at most); the host from node exporter",
            ),
            Panel(
                "Memory",
                [
                    Q(
                        'sum by (job) (process_resident_memory_bytes{job=~"capture|normalizer|sink"})',
                        "{{job}}",
                    ),
                    Q("node_memory_MemAvailable_bytes", "host available"),
                ],
                "Resident memory of each service, and what the host has left",
                "bytes",
            ),
            Panel(
                "Disk",
                [
                    Q("pmrt:disk_used:ratio", "root disk used"),
                ],
                "Retention keeps it under 200 GB: ClickHouse TTLs, the raw topic's 6 h / 40 GiB",
                "percentunit",
            ),
        ],
    ),
    Row(
        "Backups",
        [
            Panel(
                "Newest backup, age",
                [Q("time() - (pmrt_backup_newest_timestamp_seconds > 0)")],
                "Taken every day at 09:45 UTC, of the tables kept for good; an alert at 26 hours. "
                "Empty while backups aren't set up",
                "s",
                "stat",
                height=4,
                thresholds=[(None, "green"), (26 * 3600, "red")],
            ),
            Panel(
                "Newest full one, age",
                [Q("time() - (pmrt_backup_full_timestamp_seconds > 0)")],
                "Taken every week, and restored and compared before it counts",
                "s",
                "stat",
                height=4,
                thresholds=[(None, "green"), (8 * 86400, "yellow")],
            ),
            Panel(
                "In the bucket",
                [Q("pmrt_backup_stored_bytes")],
                "Everything the backups take up; Backblaze's first 10 GB are free",
                "decbytes",
                "stat",
                height=4,
                thresholds=[(None, "green"), (9e9, "yellow")],
            ),
        ],
    ),
]


def query_variable(name: str, label: str, description: str, sql: str) -> dict[str, Any]:
    """A drop-down filled by a ClickHouse query: the first column is the value, the second the label."""
    sql = sql.strip()
    return {
        "type": "query",
        "name": name,
        "label": label,
        "description": description,
        "datasource": CLICKHOUSE,
        "query": {
            "refId": name,
            "editorType": "sql",
            "rawSql": sql,
            "format": 1,
            "pluginVersion": CLICKHOUSE_PLUGIN,
        },
        "definition": sql,
        "refresh": 2,  # on time range change
        "sort": 0,  # in the query's order
        "multi": False,
        "includeAll": False,
        "current": {},
        "options": [],
        "hide": 0,
        "regex": "",
        "skipUrlSync": False,
    }


# --- Markets: ClickHouse through Grafana's ClickHouse plugin -----------------------------
# Prices are stored in millionths of a dollar (1_000_000 = $1, a sure thing) and times in
# epoch milliseconds. The plugin replaces $__fromTime_ms and $__toTime_ms with the time
# range, which these compare to the raw ms column so ClickHouse can still use the sort key,
# and $__interval_s with the panel's bucket. ${market:singlequote} is the market picked in
# the drop-down. Trades are read FINAL so a row the sink wrote twice counts once.
IN_RANGE = "ts BETWEEN toUnixTimestamp64Milli($__fromTime_ms) AND toUnixTimestamp64Milli($__toTime_ms)"
MINUTE_IN_RANGE = IN_RANGE.replace("ts BETWEEN", "minute BETWEEN")
BUCKET = "toStartOfInterval(fromUnixTimestamp64Milli(ts), INTERVAL $__interval_s second)"
MARKET = "${market:singlequote}"
ITS_TOKENS = f"asset_id IN (SELECT asset_id FROM pm.outcomes WHERE market = {MARKET})"
ITS_OUTCOMES = f"""(
    SELECT asset_id, ifNull(outcome, concat('Outcome ', toString(outcome_index + 1))) AS outcome
    FROM pm.outcomes FINAL
    WHERE market = {MARKET}
) AS o"""
BY_OUTCOME = "${__field.labels.outcome}"  # one series per outcome, named after it
SHOW_MARKET = "/d/pmrt-markets/markets?${__url_time_range}&var-market=${__data.fields.Id}"

# Only markets that had both a bid and an ask at some change in the range: the price and
# spread charts need the two, so a market traded once with a still book, or one so nearly
# decided that nobody sells it any more, would open on empty charts (five-minute smoke tests
# picked one of each).
MARKET_VARIABLE = query_variable(
    "market",
    "Market",
    "The 50 markets with the most USDC traded in the time range, among those with a price to chart in it",
    f"""
SELECT market, ifNull(question, market) AS label
FROM (
    SELECT market, sum(price * size) AS traded
    FROM pm.trades
    WHERE {IN_RANGE} AND market IN (
        SELECT market FROM pm.tob
        WHERE {IN_RANGE} AND bid IS NOT NULL AND ask IS NOT NULL GROUP BY market
    )
    GROUP BY market
    ORDER BY traded DESC
    LIMIT 50
) AS t
LEFT JOIN (
    SELECT market, any(question) AS question FROM pm.outcomes FINAL GROUP BY market
) AS q USING (market)
ORDER BY traded DESC
""",
)

MARKETS = [
    Row(
        "All markets",
        [
            Panel(
                "Markets named",
                [
                    SQL(
                        "SELECT uniqExact(market) AS markets FROM pm.outcomes FINAL WHERE market != ''",
                        table=True,
                    )
                ],
                "Markets capture has listed and named so far, whatever the time range",
                kind="stat",
                width=6,
                height=4,
            ),
            Panel(
                "Markets traded",
                [
                    SQL(
                        f"SELECT uniqExact(market) AS markets FROM pm.trades FINAL WHERE {IN_RANGE}",
                        table=True,
                    )
                ],
                "Markets with at least one trade in the time range",
                kind="stat",
                width=6,
                height=4,
            ),
            Panel(
                "Trades",
                [SQL(f"SELECT count() AS trades FROM pm.trades FINAL WHERE {IN_RANGE}", table=True)],
                "Trades in the time range, each counted once",
                kind="stat",
                width=6,
                height=4,
            ),
            Panel(
                "USDC traded",
                [
                    SQL(
                        f"SELECT sum(price * size) / 1e6 AS usdc FROM pm.trades FINAL WHERE {IN_RANGE}",
                        table=True,
                    )
                ],
                "Price times shares, over every trade in the time range",
                "currencyUSD",
                kind="stat",
                width=6,
                height=4,
            ),
            Panel(
                "Most traded markets",
                [
                    SQL(
                        f"""
SELECT
    t.market AS Id,
    ifNull(any(o.question), t.market) AS Market,
    count() AS Trades,
    sum(t.price * t.size) / 1e6 AS USDC,
    argMax(o.outcome, t.ts) AS `Last trade`,
    argMax(t.price, t.ts) / 1e6 AS Price
FROM (SELECT market, asset_id, ts, price, size FROM pm.trades FINAL WHERE {IN_RANGE}) AS t
LEFT JOIN (SELECT asset_id, outcome, question FROM pm.outcomes FINAL) AS o ON o.asset_id = t.asset_id
GROUP BY t.market
ORDER BY USDC DESC
LIMIT 20
""",
                        table=True,
                    )
                ],
                "The 20 markets with the most USDC traded in the time range. Click one to show it below.",
                kind="table",
                width=14,
                height=10,
                columns={
                    # The link below reads Id's displayed value. As text, so Grafana doesn't
                    # read a 0x… market id as a number and link to "8.6e+50 Sept"
                    "Id": {"custom.hidden": True, "unit": "string"},
                    "Market": {
                        "links": [{"title": "Show this market below", "url": SHOW_MARKET}],
                        "custom.width": 400,  # questions are long; the numbers aren't
                    },
                    "Trades": {"custom.width": 80},
                    "USDC": {"unit": "currencyUSD", "decimals": 0, "custom.width": 100},
                    "Price": {"unit": "percentunit", "decimals": 1, "custom.width": 80},
                },
            ),
            Panel(
                "USDC traded",
                [
                    SQL(
                        f"""
SELECT {BUCKET} AS time, sum(price * size) / 1e6 AS USDC
FROM pm.trades FINAL
WHERE {IN_RANGE}
GROUP BY time
ORDER BY time
"""
                    )
                ],
                "Across every market, per time bucket",
                "currencyUSD",
                width=10,
                height=10,
                bars=True,
                min_interval="1m",
            ),
        ],
    ),
    Row(
        "${market:text}",
        [
            Panel(
                "About this market",
                [
                    SQL(
                        f"""
SELECT
    any(question) AS Question,
    any(event) AS Event,
    arrayStringConcat(
        arrayMap(x -> x.2, arraySort(groupArray((outcome_index, ifNull(outcome, '?'))))), ' / '
    ) AS Outcomes,
    fromUnixTimestamp64Milli(any(end_ts)) AS Ends
FROM pm.outcomes FINAL
WHERE market = {MARKET}
""",
                        table=True,
                    )
                ],
                "From Polymarket's listing, as capture last recorded it",
                kind="table",
                width=24,
                height=4,
            ),
            Panel(
                "Price by outcome",
                [
                    SQL(
                        f"""
SELECT {BUCKET} AS time, o.outcome AS outcome, argMax((t.bid + t.ask) / 2e6, t.ts) AS mid
FROM (
    SELECT asset_id, ts, bid, ask
    FROM pm.tob
    WHERE {ITS_TOKENS} AND {IN_RANGE} AND bid IS NOT NULL AND ask IS NOT NULL
) AS t
INNER JOIN {ITS_OUTCOMES} ON o.asset_id = t.asset_id
GROUP BY time, outcome
ORDER BY time
"""
                    )
                ],
                "The midpoint of the best bid and ask: the market's implied probability",
                "percentunit",
                width=16,
                height=9,
                max=1,
                display_name=BY_OUTCOME,
                min_interval="15s",
            ),
            Panel(
                "USDC traded by outcome",
                [
                    SQL(
                        f"""
SELECT {BUCKET} AS time, o.outcome AS outcome, sum(t.price * t.size) / 1e6 AS usdc
FROM (SELECT asset_id, ts, price, size FROM pm.trades FINAL WHERE {ITS_TOKENS} AND {IN_RANGE}) AS t
INNER JOIN {ITS_OUTCOMES} ON o.asset_id = t.asset_id
GROUP BY time, outcome
ORDER BY time
"""
                    )
                ],
                "Price times shares, per time bucket",
                "currencyUSD",
                width=8,
                height=9,
                bars=True,
                display_name=BY_OUTCOME,
                min_interval="1m",
            ),
            Panel(
                "Spread",
                [
                    SQL(
                        f"""
SELECT fromUnixTimestamp64Milli(d.minute) AS time, o.outcome AS outcome, d.spread / 1e4 AS spread
FROM (
    SELECT asset_id, minute, spread
    FROM pm.depth_1m FINAL
    WHERE {ITS_TOKENS} AND {MINUTE_IN_RANGE} AND spread IS NOT NULL
) AS d
INNER JOIN {ITS_OUTCOMES} ON o.asset_id = d.asset_id
ORDER BY time
"""
                    )
                ],
                "Best ask minus best bid, in cents, at the end of each minute",
                "suffix:¢",
                width=12,
                height=8,
                decimals=1,
                display_name=BY_OUTCOME,
            ),
            Panel(
                "Liquidity within 5¢ of the mid",
                [
                    SQL(
                        f"""
SELECT fromUnixTimestamp64Milli(d.minute) AS time, o.outcome AS outcome,
    d.bid_notional_5c + d.ask_notional_5c AS usdc
FROM (
    SELECT asset_id, minute, bid_notional_5c, ask_notional_5c
    FROM pm.depth_1m FINAL
    WHERE {ITS_TOKENS} AND {MINUTE_IN_RANGE}
) AS d
INNER JOIN {ITS_OUTCOMES} ON o.asset_id = d.asset_id
ORDER BY time
"""
                    )
                ],
                "USDC resting in the book within 5¢ of the midpoint, either side, at the end of each minute",
                "currencyUSD",
                width=12,
                height=8,
                display_name=BY_OUTCOME,
            ),
            Panel(
                "Latest trades",
                [
                    SQL(
                        f"""
SELECT
    fromUnixTimestamp64Milli(t.ts) AS Time,
    o.outcome AS Outcome,
    t.side AS Side,
    t.price / 1e6 AS Price,
    t.size AS Shares,
    t.price * t.size / 1e6 AS USDC
FROM (
    SELECT asset_id, ts, side, price, size
    FROM pm.trades FINAL
    WHERE {ITS_TOKENS} AND {IN_RANGE}
    ORDER BY ts DESC
    LIMIT 50
) AS t
INNER JOIN {ITS_OUTCOMES} ON o.asset_id = t.asset_id
ORDER BY Time DESC
""",
                        table=True,
                    )
                ],
                "The 50 most recent trades in the time range; Side is the taker's",
                kind="table",
                width=24,
                height=9,
                columns={
                    "Price": {"unit": "percentunit", "decimals": 1},
                    "Shares": {"decimals": 2},
                    "USDC": {"unit": "currencyUSD", "decimals": 2},
                },
            ),
        ],
    ),
]


def target(q: Q | SQL, ref: str, datasource: dict[str, str]) -> dict[str, Any]:
    if isinstance(q, Q):
        return {"refId": ref, "expr": q.expr, "legendFormat": q.legend or "__auto", "datasource": datasource}
    return {
        "refId": ref,
        "datasource": datasource,
        "editorType": "sql",
        "rawSql": q.sql.strip(),
        "format": 1 if q.table else 0,  # the plugin's table and time series formats
        "queryType": "table" if q.table else "timeseries",
        "pluginVersion": CLICKHOUSE_PLUGIN,
    }


def panel_json(p: Panel, pid: int, x: int, y: int, datasource: dict[str, str] = DATASOURCE) -> dict[str, Any]:
    targets = [target(q, chr(65 + i), datasource) for i, q in enumerate(p.queries)]
    defaults: dict[str, Any] = {
        "unit": p.unit,
        "thresholds": {
            "mode": "absolute",
            "steps": [{"value": value, "color": color} for value, color in p.thresholds],
        },
    }
    if p.min is not None:
        defaults["min"] = p.min
    if p.max is not None:
        defaults["max"] = p.max
    if p.decimals is not None:
        defaults["decimals"] = p.decimals
    if p.display_name:
        defaults["displayName"] = p.display_name
    if p.kind == "table":
        defaults["custom"] = {"align": "auto", "cellOptions": {"type": "auto"}, "inspect": False}
        options: dict[str, Any] = {"showHeader": True, "cellHeight": "sm"}
    elif p.kind == "stat":
        defaults["color"] = {"mode": "thresholds"}
        options = {
            "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
            "colorMode": "value",
            "graphMode": "area",
            "textMode": "auto",
            "justifyMode": "auto",
        }
    else:
        defaults["custom"] = {"lineWidth": 1, "fillOpacity": 10, "showPoints": "never", "spanNulls": False}
        if p.bars:
            defaults["custom"].update(
                drawStyle="bars", fillOpacity=80, stacking={"mode": "normal", "group": "A"}
            )
        defaults["color"] = {"mode": "palette-classic"}
        options = {
            "legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
            "tooltip": {"mode": "multi", "sort": "desc"},
        }
    overrides = [
        {
            "matcher": {"id": "byName", "options": name},
            "properties": [{"id": prop, "value": value} for prop, value in props.items()],
        }
        for name, props in p.columns.items()
    ]
    panel = {
        "id": pid,
        "type": p.kind,
        "title": p.title,
        "description": p.description,
        "datasource": datasource,
        "gridPos": {"x": x, "y": y, "w": p.width, "h": p.height},
        "targets": targets,
        "fieldConfig": {"defaults": defaults, "overrides": overrides},
        "options": options,
    }
    if p.min_interval:
        panel["interval"] = p.min_interval
    return panel


def dashboard(
    uid: str,
    title: str,
    description: str,
    rows: list[Row],
    *,
    datasource: dict[str, str] = DATASOURCE,
    variables: list[dict[str, Any]] | None = None,
    refresh: str = "30s",
) -> dict[str, Any]:
    panels: list[dict[str, Any]] = []
    pid, y = 1, 0
    for row in rows:
        panels.append(
            {
                "id": pid,
                "type": "row",
                "title": row.title,
                "collapsed": False,
                "gridPos": {"x": 0, "y": y, "w": 24, "h": 1},
                "panels": [],
            }
        )
        pid, y = pid + 1, y + 1
        x, line = 0, 0
        for p in row.panels:
            if x + p.width > 24:
                x, y = 0, y + line
                line = 0
            panels.append(panel_json(p, pid, x, y, p.datasource or datasource))
            pid, x, line = pid + 1, x + p.width, max(line, p.height)
        y += line
    return {
        "uid": uid,
        "title": title,
        "description": description,
        "tags": ["pmrt"],
        "timezone": "utc",
        "editable": False,
        "graphTooltip": 1,
        "refresh": refresh,
        "schemaVersion": 41,
        "version": 1,
        "time": {"from": "now-6h", "to": "now"},
        "templating": {"list": variables or []},
        "annotations": {"list": []},
        "links": [LINKS],
        "panels": panels,
    }


# Each dashboard links to the others (every dashboard here is tagged pmrt)
LINKS = {
    "type": "dashboards",
    "title": "Dashboards",
    "tags": ["pmrt"],
    "asDropdown": False,
    "includeVars": False,
    "keepTime": True,
    "targetBlank": False,
}


DASHBOARDS = {
    "pmrt-overview.json": dashboard(
        "pmrt-overview",
        "Platform overview",
        "Capture, normalizer, sink, ClickHouse and the host, from Prometheus; completeness from ClickHouse"
        " (generated by scripts/dashboards.py)",
        OVERVIEW,
    ),
    "pmrt-markets.json": dashboard(
        "pmrt-markets",
        "Markets",
        "Prices, trades and liquidity per market, from ClickHouse (generated by scripts/dashboards.py)",
        MARKETS,
        datasource=CLICKHOUSE,
        variables=[MARKET_VARIABLE],
        refresh="1m",
    ),
}


def render(board: dict[str, Any]) -> str:
    return json.dumps(board, indent=2, sort_keys=True) + "\n"


def expressions() -> list[str]:
    """Every PromQL expression in the dashboards (the metrics contract test reads these)."""
    return [
        t["expr"]
        for board in DASHBOARDS.values()
        for p in board["panels"]
        for t in p.get("targets", [])
        if "expr" in t
    ]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--check", action="store_true", help="fail if the committed JSON is out of date")
    args = parser.parse_args(argv)
    stale = []
    for name, board in DASHBOARDS.items():
        path = OUT / name
        text = render(board)
        if args.check:
            if not path.exists() or path.read_text() != text:
                stale.append(name)
        else:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)
            print(f"wrote {path.relative_to(OUT.parent.parent.parent.parent)}")
    if stale:
        print(f"out of date: {', '.join(stale)}; run: uv run python scripts/dashboards.py", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
