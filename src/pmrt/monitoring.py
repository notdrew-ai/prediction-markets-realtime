"""Checks that the monitoring itself works, against a live Prometheus (the chaos test).

    python -m pmrt.monitoring metrics --out out/monitoring-metrics.json
    python -m pmrt.monitoring alerts --start 1766100000 --end 1766102400 --lanes 2 \\
        --alert-log out/alerts.jsonl --out out/monitoring-alerts.json

``metrics`` (while everything runs): every target answers, every metric the rules and
dashboards use exists, and every recording rule produces series. A metric renamed by a
ClickHouse or Redpanda upgrade would otherwise leave an alert silently empty.

``alerts`` (after the run): the alerts the chaos test's failures should cause fired, in
every lane, the ones that would mean lost or bad data didn't, and each service that was
down reached the alert log both firing and resolved. Every alert in the rules must be in
exactly one of REQUIRED, ALLOWED and FORBIDDEN, so a new alert can't skip this test.

``phone`` (after the chaos test): the alerts reached the phone channel too. The chaos test
sends them to a throwaway ntfy topic, and this reads the topic back: each service that was
down must be there, firing and resolved, just as a phone would have shown it.

    NTFY_TOPIC=... python -m pmrt.monitoring phone --start 1766100000 --lanes 2

``heartbeat`` (after the chaos test): the Watchdog reached the outside check every minute
while everything else was breaking, so a silence there means the monitoring itself, or
the host, is down. The chaos test stands in for the check with a web server and reads its
access log.

    python -m pmrt.monitoring heartbeat --start 1766100000 --end 1766102400 --check-log out/heartbeats.txt

``dashboards`` (CI and the smoke test): every ClickHouse query in the dashboards runs
through Grafana, as a panel would run it: Grafana's ClickHouse plugin, its macros, and
the read-only ClickHouse user it signs in as. Variables get their first option, as when
the dashboard opens. With ``--require-rows`` every query must return rows too. Reports
row counts and times only, never the rows.

    GRAFANA_ADMIN_PASSWORD=... python -m pmrt.monitoring dashboards --require-rows
"""

from __future__ import annotations

import argparse
import base64
import itertools
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import yaml

RULES = Path("docker/monitoring/prometheus/rules/pmrt.yml")
DASHBOARDS = Path("docker/monitoring/grafana/dashboards")

# What the chaos test's failures must cause: ClickHouse down for 3 minutes (the target is
# down, inserts fail), every lane's capture and normalizer down at once for two and a half
# (their targets, and gaps on many connections at once). Watchdog proves rules are
# evaluated end to end.
REQUIRED = {"TargetDown", "SinkInsertsFailing", "SourceGaps", "Watchdog"}


def targets_down(lanes: int) -> list[dict[str, str]]:
    """The targets the chaos test takes down for longer than TargetDown waits."""
    return [
        {"job": "clickhouse"},
        *({"job": job, "lane": str(lane)} for lane in range(lanes) for job in ("capture", "normalizer")),
    ]


def required(lanes: int) -> list[tuple[str, dict[str, str]]]:
    """The alerts that must fire, with the labels they must have: per lane where they are."""
    return [
        *(("TargetDown", target) for target in targets_down(lanes)),
        *(("SourceGaps", {"lane": str(lane)}) for lane in range(lanes)),
        ("SinkInsertsFailing", {}),
        ("Watchdog", {}),
    ]


# Can fire during the test without anything being wrong: services killed on purpose,
# reconnects, catch-up after a restart, and the runner's own disk.
ALLOWED = {
    "CaptureConnectionsDown",
    "CaptureDeliverySlow",
    "CaptureNotStreaming",
    "CaptureOverflowing",
    "DiskSpace",
    "NormalizerBehind",  # the warning (2 minutes) only; the critical one is checked below
    "NormalizerSlow",
    "SinkBehind",
    "SourceLagging",  # Polymarket's side, not the platform's
    "UniverseRefreshStale",
}
# Would mean data lost, stored wrong, or the platform not coping: the test fails.
FORBIDDEN = {
    "AlertsNotDelivered",
    "BackupStale",
    "BooksDisagree",
    "BooksUnsynced",
    "CaptureDroppingRecords",
    "CheckpointStale",
    "ClickHouseInsertsRejected",
    "ClickHouseTooManyParts",
    "HourlyViewsFailing",
    "NormalizerDeadLetters",
    "NormalizerStalled",
    "RawRecordsMissing",
    "ResultsOverdue",
    "RedpandaDiskSpace",
    "RulesFailing",
    "SinkDeadLetters",
    "SinkStalled",
    "StoreDiffers",
    "StoreUnchecked",
}
FORBIDDEN_SEVERITIES = {"NormalizerBehind": "critical"}

_KEYWORDS = {"and", "or", "unless", "bool", "offset", "group_left", "group_right", "inf", "nan"}
_CLAUSE = re.compile(r"\b(by|without|on|ignoring|group_left|group_right)\s*\([^)]*\)")
_STRING = re.compile(r'"(?:\\.|[^"\\])*"|\'(?:\\.|[^\'\\])*\'')
_NAME = re.compile(r"(?<![\w:.])([A-Za-z_:][A-Za-z0-9_:]*)(?![\w:])(\s*\()?")


def metric_names(expr: str) -> set[str]:
    """The metric names a PromQL expression reads (not functions, labels or keywords)."""
    text = _STRING.sub('""', expr)
    text = re.sub(r"\{[^}]*\}", "", text)  # label matchers
    text = re.sub(r"\[[^\]]*\]", "", text)  # ranges and subqueries
    text = _CLAUSE.sub("", text)  # by (...), on (...), group_left (...)
    names = set()
    for match in _NAME.finditer(text):
        name, call = match.group(1), match.group(2)
        if call or name in _KEYWORDS or name.startswith("__"):
            continue  # a function or aggregation, or a keyword
        names.add(name)
    return names


def load_rules(path: Path = RULES) -> list[dict[str, Any]]:
    data = yaml.safe_load(path.read_text())
    return [rule for group in data["groups"] for rule in group["rules"]]


def dashboard_expressions(directory: Path = DASHBOARDS) -> list[str]:
    exprs = []
    for path in sorted(directory.glob("*.json")):
        board = json.loads(path.read_text())
        exprs += [t["expr"] for p in board["panels"] for t in p.get("targets", []) if t.get("expr")]
    return exprs


def referenced(rules: list[dict[str, Any]], exprs: list[str]) -> tuple[set[str], set[str]]:
    """(metrics read from targets, recording rules read) across the rules and dashboards."""
    records = {r["record"] for r in rules if "record" in r}
    names: set[str] = set()
    for expr in [r["expr"] for r in rules] + exprs:
        names |= metric_names(str(expr))
    used_records = names & records
    return names - records - {"ALERTS"}, used_records


def unclassified(rules: list[dict[str, Any]]) -> set[str]:
    alerts = {r["alert"] for r in rules if "alert" in r}
    classes = [REQUIRED, ALLOWED, FORBIDDEN]
    twice = {a for a in alerts if sum(a in c for c in classes) > 1}
    return (alerts - set().union(*classes)) | twice


# --- against a live Prometheus --------------------------------------------------------


def api(base: str, path: str, **params: Any) -> Any:
    url = f"{base.rstrip('/')}/api/v1/{path}?{urllib.parse.urlencode(params)}"
    with urllib.request.urlopen(url, timeout=30) as response:  # noqa: S310 (a URL we're given)
        body = json.load(response)
    if body.get("status") != "success":
        raise RuntimeError(f"{path}: {body}")
    return body["data"]


OURS = ("capture", "normalizer", "sink", "backup", "verifier")


def external(name: str) -> bool:
    """A metric from Redpanda, ClickHouse, the host or the monitoring, not our services."""
    return not name.startswith(("pmrt", "process_"))


def check_metrics(
    base: str, rules: list[dict[str, Any]], exprs: list[str], *, external_only: bool = False
) -> dict[str, Any]:
    """``external_only`` checks just the third-party side (CI, where our services don't run):
    metrics, targets and recording rules that don't depend on our own services."""
    names, _ = referenced(rules, exprs)
    records = sorted(r["record"] for r in rules if "record" in r)
    if external_only:
        names = {n for n in names if external(n)}
        records = [
            r["record"]
            for r in rules
            if "record" in r and all(external(n) for n in metric_names(str(r["expr"])))
        ]
    present = set(api(base, "label/__name__/values"))
    down = sorted({r["metric"].get("job", "?") for r in api(base, "query", query="up == 0")["result"]})
    if external_only:
        down = [job for job in down if job not in OURS]
    empty = [r for r in records if not api(base, "query", query=f"count({r})")["result"]]
    report = {
        "external_only": external_only,
        "recording_rules_checked": len(records),
        "targets_down": down,
        "metrics_referenced": len(names),
        "metrics_missing": sorted(names - present),
        "recording_rules_empty": empty,
    }
    report["ok"] = not (down or report["metrics_missing"] or empty)
    return report


def fired(base: str, start: float, end: float, step: int = 15) -> list[dict[str, Any]]:
    """Each alert series that was firing at some point between ``start`` and ``end``."""
    result = api(base, "query_range", query='ALERTS{alertstate="firing"}', start=start, end=end, step=step)[
        "result"
    ]
    out = []
    for series in result:
        labels = {k: v for k, v in series["metric"].items() if k not in ("__name__", "alertstate")}
        times = [float(t) for t, _ in series["values"]]
        out.append({"labels": labels, "first": min(times), "last": max(times), "samples": len(times)})
    return out


def judge(alerts: list[dict[str, Any]], log: list[dict[str, Any]], lanes: int = 1) -> dict[str, Any]:
    """Compare what fired (and what reached the alert log) with the expectations above."""

    def has(labels: dict[str, str], want: dict[str, str]) -> bool:
        return all(labels.get(k) == v for k, v in want.items())

    missing = [
        {"alertname": name, **want}
        for name, want in required(lanes)
        if not any(a["labels"].get("alertname") == name and has(a["labels"], want) for a in alerts)
    ]
    bad = [
        a
        for a in alerts
        if a["labels"].get("alertname") in FORBIDDEN
        or FORBIDDEN_SEVERITIES.get(a["labels"].get("alertname", "")) == a["labels"].get("severity")
    ]
    known = REQUIRED | ALLOWED | FORBIDDEN
    unknown = [a for a in alerts if a["labels"].get("alertname") not in known]

    delivery = {
        f"{' '.join(target.values())} {status}": any(
            r.get("alertname") == "TargetDown"
            and r.get("status") == status
            and has(r.get("labels") or {}, target)
            for r in log
        )
        for target in targets_down(lanes)
        for status in ("firing", "resolved")
    }
    by_name: dict[str, int] = {}
    for a in alerts:
        by_name[a["labels"].get("alertname", "?")] = by_name.get(a["labels"].get("alertname", "?"), 0) + 1
    return {
        "fired": dict(sorted(by_name.items())),
        "required_missing": missing,
        "forbidden_fired": bad,
        "unknown_fired": unknown,
        "delivery": delivery,
        "alert_log_records": len(log),
        "ok": not (missing or bad or unknown) and all(delivery.values()),
    }


def read_log(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


# --- the phone channel: what reached the ntfy topic --------------------------------------


def ntfy_messages(base: str, topic: str, since: float) -> list[dict[str, Any]]:
    """The messages a ntfy topic has kept since ``since`` (ntfy.sh keeps them 12 hours)."""
    url = f"{base.rstrip('/')}/{urllib.parse.quote(topic, safe='')}/json?poll=1&since={int(since)}"
    with urllib.request.urlopen(url, timeout=30) as response:  # noqa: S310 (a URL we're given)
        lines = response.read().decode().splitlines()
    events = [json.loads(line) for line in lines if line.strip()]
    return [e for e in events if e.get("event") == "message"]


def judge_phone(messages: list[dict[str, Any]], lanes: int = 1) -> dict[str, Any]:
    """Each service that was down must have reached the phone, firing and resolved. Titles
    are counted; the messages themselves aren't reported."""

    def arrived(title: str, target: dict[str, str]) -> bool:
        wanted = [f"{k}={v}" for k, v in target.items()]
        return any(
            m.get("title") == title and all(re.search(rf"\b{w}\b", m.get("message") or "") for w in wanted)
            for m in messages
        )

    titles: dict[str, int] = {}
    for m in messages:
        titles[m.get("title") or "?"] = titles.get(m.get("title") or "?", 0) + 1
    delivery = {
        f"{' '.join(target.values())} {status}": arrived(title, target)
        for target in targets_down(lanes)
        for status, title in (("firing", "Critical: TargetDown"), ("resolved", "Resolved: TargetDown"))
    }
    return {
        "messages": len(messages),
        "titles": dict(sorted(titles.items())),
        "delivery": delivery,
        "ok": all(delivery.values()),
    }


# --- the dead man's switch: what reached the outside check ----------------------------------

_REQUEST = re.compile(r'\[(\d{2}/[A-Z][a-z]{2}/\d{4} \d{2}:\d{2}:\d{2})\] "GET ')
CHECK_PERIOD_S = 120.0  # the period the real check is set to (infra/README.md)


def judge_heartbeat(lines: list[str], start: float, end: float) -> dict[str, Any]:
    """``lines``: the access log of the check's stand-in (Python's http.server, in UTC). No
    silence between ``start`` and ``end`` may outlast the check's period."""
    found = (_REQUEST.search(line) for line in lines)
    times = sorted(
        datetime.strptime(m.group(1), "%d/%b/%Y %H:%M:%S").replace(tzinfo=UTC).timestamp() for m in found if m
    )
    inside = [t for t in times if start <= t <= end]
    longest = max(b - a for a, b in itertools.pairwise([start, *inside, end]))
    return {
        "heartbeats": len(inside),
        "seconds": round(end - start),
        "longest_silence_s": round(longest),
        "ok": bool(inside) and longest <= CHECK_PERIOD_S,
    }


# --- through a live Grafana: the ClickHouse dashboards ------------------------------------

CLICKHOUSE_PLUGIN = "grafana-clickhouse-datasource"
OPTIONS_TRIED = 10  # of a drop-down, before a panel counts as empty
_VARIABLE = re.compile(r"\$\{(\w+)(?::(\w+))?\}|\$(\w+)")


def substitute(sql: str, values: dict[str, str]) -> str:
    """Put each variable's value in, as Grafana does before it sends a panel's query.
    Macros (``$__...``) and unknown names stay for the plugin; formats other than plain and
    ``singlequote`` fail loudly rather than be guessed."""

    def one(match: re.Match[str]) -> str:
        name, fmt = match.group(1) or match.group(3), match.group(2)
        if name not in values:
            return match.group(0)
        if fmt == "singlequote":
            return "'" + values[name].replace("\\", "\\\\").replace("'", "\\'") + "'"
        if fmt in (None, "raw"):
            return values[name]
        raise ValueError(f"${{{name}:{fmt}}}: this check doesn't handle the {fmt} format")

    return _VARIABLE.sub(one, sql)


def grafana(base: str, path: str, auth: str, body: dict[str, Any] | None = None) -> Any:
    request = urllib.request.Request(  # noqa: S310 (a URL we're given)
        f"{base.rstrip('/')}{path}",
        data=None if body is None else json.dumps(body).encode(),
        headers={"Authorization": auth, "Content-Type": "application/json"},
        method="GET" if body is None else "POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=60) as response:  # noqa: S310
            return json.load(response)
    except urllib.error.HTTPError as exc:  # a failed query's message is in the body
        raise RuntimeError(f"HTTP {exc.code}: {exc.read().decode(errors='replace')[:300]}") from None


def run_query(
    base: str, auth: str, datasource: dict[str, Any], sql: str, fmt: int
) -> tuple[int, list[Any], int]:
    """(rows, the first column's values, milliseconds) of one query over the last 6 hours."""
    body = {
        "queries": [
            {
                "refId": "A",
                "datasource": datasource,
                "editorType": "sql",
                "rawSql": sql,
                "format": fmt,
                "intervalMs": 60_000,
                "maxDataPoints": 500,
            }
        ],
        "from": "now-6h",
        "to": "now",
    }
    started = time.monotonic()
    result = grafana(base, "/api/ds/query", auth, body)["results"]["A"]
    ms = round((time.monotonic() - started) * 1000)
    if result.get("error"):
        raise RuntimeError(result["error"][:300])
    rows, first = 0, []
    for frame in result.get("frames", []):
        values = frame.get("data", {}).get("values", [])
        if values:
            rows += len(values[0])
            first = first or values[0]
    return rows, first, ms


def wait_for_grafana(base: str, auth: str, *, timeout_s: float = 180, every_s: float = 2) -> None:
    """Until Grafana answers its health check with its database ready. Docker reports the
    container started before Grafana listens, and a request then is reset."""
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            if grafana(base, "/api/health", auth).get("database") == "ok":
                return
        except (OSError, RuntimeError):  # refused, reset, or an HTTP error while it starts
            pass
        if time.monotonic() >= deadline:
            raise RuntimeError(f"Grafana at {base} didn't answer its health check in {timeout_s:.0f} s")
        time.sleep(every_s)


def check_dashboards(base: str, auth: str, directory: Path, *, require_rows: bool) -> dict[str, Any]:
    wait_for_grafana(base, auth)
    health = grafana(base, "/api/datasources/uid/clickhouse/health", auth)
    report: dict[str, Any] = {"datasource_health": health.get("status"), "dashboards": {}}
    failed: list[str] = [] if health.get("status") == "OK" else ["datasource health"]
    for path in sorted(directory.glob("*.json")):
        board = json.loads(path.read_text())
        queries = run_board(base, auth, board, failed, require_rows=require_rows)
        if queries:
            report["dashboards"][board["title"]] = queries
    report["failed"] = failed
    report["ok"] = not failed and bool(report["dashboards"])
    return report


def run_board(
    base: str, auth: str, board: dict[str, Any], failed: list[str], *, require_rows: bool
) -> dict[str, dict[str, Any]]:
    """Rows and time of each ClickHouse query on one dashboard; what failed goes on ``failed``.

    A panel that has to show rows gets a second chance with the drop-down's next option, and so
    on: its first one is the busiest market, which can be a game that's just ending. Then hardly
    anyone quotes both sides, and there's no spread to show."""
    options: dict[str, list[str]] = {}  # of each drop-down
    queries: dict[str, dict[str, Any]] = {}

    def choices(sql: str) -> list[dict[str, str]]:
        asked = {match.group(1) or match.group(3) for match in _VARIABLE.finditer(sql)}
        most = max((len(options[name]) for name in asked & options.keys()), default=1)
        return [
            {
                name: (found[i] if i < len(found) else found[0]) if found else ""
                for name, found in options.items()
            }
            for i in range(max(most, 1) if require_rows else 1)
        ]

    def run(name: str, datasource: dict[str, Any], sql: str, fmt: int) -> list[Any]:
        for tried, values in enumerate(choices(sql), start=1):
            try:
                rows, first, ms = run_query(base, auth, datasource, substitute(sql, values), fmt)
            except (RuntimeError, ValueError) as exc:
                queries[name] = {"error": str(exc)}
                failed.append(f"{board['title']}: {name}")
                return []
            queries[name] = {"rows": rows, "ms": ms} | ({"options_tried": tried} if tried > 1 else {})
            if rows:
                return first
        if require_rows:
            failed.append(f"{board['title']}: {name} (no rows)")
        return []

    for variable in board.get("templating", {}).get("list", []):
        if (variable.get("datasource") or {}).get("type") == CLICKHOUSE_PLUGIN:
            sql = variable["query"]["rawSql"]
            found = run(f"${variable['name']} options", variable["datasource"], sql, 1)
            options[variable["name"]] = [str(option) for option in found[:OPTIONS_TRIED]]
    for panel in board["panels"]:
        for t in panel.get("targets", []):
            if (t.get("datasource") or {}).get("type") == CLICKHOUSE_PLUGIN:
                run(f"#{panel['id']} {panel['title']}", t["datasource"], t["rawSql"], t.get("format", 1))
    return queries


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("phase", choices=["metrics", "alerts", "phone", "heartbeat", "dashboards"])
    parser.add_argument("--prometheus", default="http://127.0.0.1:9090")
    parser.add_argument("--grafana", default="http://127.0.0.1:3000")
    parser.add_argument(
        "--require-rows", action="store_true", help="dashboards: every query must return rows"
    )
    parser.add_argument("--rules", type=Path, default=RULES)
    parser.add_argument("--dashboards", type=Path, default=DASHBOARDS)
    parser.add_argument("--start", type=float, help="unix time the test started")
    parser.add_argument("--end", type=float, help="unix time the test ended (alerts, heartbeat)")
    parser.add_argument("--alert-log", type=Path, default=Path("out/alerts.jsonl"))
    parser.add_argument("--check-log", type=Path, default=Path("out/heartbeats.txt"))
    parser.add_argument("--lanes", type=int, default=1, help="alerts, phone: how many lanes ran")
    parser.add_argument("--out", type=Path)
    parser.add_argument(
        "--external-only", action="store_true", help="metrics: only Redpanda, ClickHouse, host, monitoring"
    )
    args = parser.parse_args(argv)
    rules = load_rules(args.rules)
    loose = unclassified(rules)
    if loose:
        print(f"alerts not in exactly one of REQUIRED/ALLOWED/FORBIDDEN: {sorted(loose)}", file=sys.stderr)
        return 2
    if args.phase == "metrics":
        report = check_metrics(
            args.prometheus, rules, dashboard_expressions(args.dashboards), external_only=args.external_only
        )
    elif args.phase == "phone":
        topic = os.environ.get("NTFY_TOPIC", "").strip()
        if not topic or args.start is None:
            parser.error("phone needs NTFY_TOPIC in the environment and --start")
        report = judge_phone(
            ntfy_messages(os.environ.get("NTFY_URL") or "https://ntfy.sh", topic, args.start), args.lanes
        )
    elif args.phase == "heartbeat":
        if args.start is None or args.end is None:
            parser.error("heartbeat needs --start and --end")
        report = judge_heartbeat(args.check_log.read_text().splitlines(), args.start, args.end)
    elif args.phase == "dashboards":
        password = os.environ.get("GRAFANA_ADMIN_PASSWORD", "")
        if not password:
            parser.error("dashboards needs GRAFANA_ADMIN_PASSWORD in the environment")
        auth = "Basic " + base64.b64encode(f"admin:{password}".encode()).decode()
        report = check_dashboards(args.grafana, auth, args.dashboards, require_rows=args.require_rows)
    else:
        if args.start is None or args.end is None:
            parser.error("alerts needs --start and --end")
        report = judge(fired(args.prometheus, args.start, args.end), read_log(args.alert_log), args.lanes)
    text = json.dumps(report, indent=2, sort_keys=True)
    print(text)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text + "\n")
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
