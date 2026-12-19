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


@dataclass
class Q:
    expr: str
    legend: str = ""


@dataclass
class Panel:
    title: str
    queries: list[Q]
    description: str = ""
    unit: str = "short"
    kind: str = "timeseries"  # or "stat"
    width: int = 8
    height: int = 8
    min: float | None = 0
    thresholds: list[tuple[float | None, str]] = field(default_factory=lambda: [(None, "green")])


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
                ],
                "Seconds between capture receiving a record and the normalizer processing it",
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
                "Records each consumer group still has to read (from Redpanda)",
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
        "Host",
        [
            Panel(
                "CPU cores used",
                [
                    Q("pmrt:process_cpu:cores", "{{job}}"),
                    Q('sum(rate(node_cpu_seconds_total{mode!="idle"}[1m]))', "host (all)"),
                ],
                "The Python services from their own metrics; the host from node exporter",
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
]


def panel_json(p: Panel, pid: int, x: int, y: int) -> dict[str, Any]:
    targets = [
        {"refId": chr(65 + i), "expr": q.expr, "legendFormat": q.legend or "__auto", "datasource": DATASOURCE}
        for i, q in enumerate(p.queries)
    ]
    defaults: dict[str, Any] = {
        "unit": p.unit,
        "thresholds": {
            "mode": "absolute",
            "steps": [{"value": value, "color": color} for value, color in p.thresholds],
        },
    }
    if p.min is not None:
        defaults["min"] = p.min
    if p.kind == "stat":
        defaults["color"] = {"mode": "thresholds"}
        options: dict[str, Any] = {
            "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
            "colorMode": "value",
            "graphMode": "area",
            "textMode": "auto",
            "justifyMode": "auto",
        }
    else:
        defaults["custom"] = {"lineWidth": 1, "fillOpacity": 10, "showPoints": "never", "spanNulls": False}
        defaults["color"] = {"mode": "palette-classic"}
        options = {
            "legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
            "tooltip": {"mode": "multi", "sort": "desc"},
        }
    return {
        "id": pid,
        "type": p.kind,
        "title": p.title,
        "description": p.description,
        "datasource": DATASOURCE,
        "gridPos": {"x": x, "y": y, "w": p.width, "h": p.height},
        "targets": targets,
        "fieldConfig": {"defaults": defaults, "overrides": []},
        "options": options,
    }


def dashboard(uid: str, title: str, description: str, rows: list[Row]) -> dict[str, Any]:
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
            panels.append(panel_json(p, pid, x, y))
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
        "refresh": "30s",
        "schemaVersion": 41,
        "version": 1,
        "time": {"from": "now-6h", "to": "now"},
        "templating": {"list": []},
        "annotations": {"list": []},
        "links": [],
        "panels": panels,
    }


DASHBOARDS = {
    "pmrt-overview.json": dashboard(
        "pmrt-overview",
        "Platform overview",
        "Capture, normalizer, sink, ClickHouse and the host, from Prometheus"
        " (generated by scripts/dashboards.py)",
        OVERVIEW,
    ),
}


def render(board: dict[str, Any]) -> str:
    return json.dumps(board, indent=2, sort_keys=True) + "\n"


def expressions() -> list[str]:
    """Every PromQL expression in the dashboards (the metrics contract test reads these)."""
    return [t["expr"] for board in DASHBOARDS.values() for p in board["panels"] for t in p.get("targets", [])]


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
