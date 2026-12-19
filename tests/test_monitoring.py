"""The monitoring: metrics read at scrape time, rules and dashboards that only use metrics
the services export, the alert log, and how the chaos test judges what fired."""

from __future__ import annotations

import json
import threading
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path

import pytest
import yaml
from prometheus_client import CollectorRegistry

from pmrt import alertlog, monitoring
from pmrt.capture.frames import Session
from pmrt.capture.metrics import Metrics
from pmrt.normalize.metrics import NormalizerCollector
from pmrt.normalize.service import Normalizer
from pmrt.sink.clickhouse import SinkStats
from pmrt.sink.metrics import SinkCollector

from .normalize.test_books import change
from .normalize.test_derived import message, snap
from .normalize.test_service import FakeConsumer, FakeProducer, Raw, trade

ROOT = Path(__file__).resolve().parents[1]
S = 1_000


def names(registry: CollectorRegistry) -> dict[str, list]:
    out: dict[str, list] = {}
    for metric in registry.collect():
        for sample in metric.samples:
            out.setdefault(sample.name, []).append(sample)
    return out


def capture_registry() -> CollectorRegistry:
    m = Metrics()
    m.frame("c000", 120)
    m.opened("c000")
    m.closed("c000", "1006 abnormal")
    m.delivered(Session("c000").data(b"x", recv_ns=1), True)
    m.sink_stats({"sent": 1, "delivered": 1, "dropped": 0, "overflow_bytes": 0})
    m.universe_refresh.set(1)
    return m.registry


def normalizer(tmp_path: Path) -> Normalizer:
    producer = FakeProducer()
    records = [
        Raw("c0", snap("a", 1 * S), 1 * S, 0),
        Raw("c0", message(2 * S, change("a", 11, "BUY", "0.41", "7", "0.41", "0.42")), 2 * S, 1),
        Raw("c0", trade(3 * S), 3 * S, 2),
    ]
    consumer = FakeConsumer(records, producer)
    n = Normalizer(
        consumer,
        producer,
        commit_every_s=0,
        checkpoint_path=tmp_path / "n.ckpt.json.gz",
        checkpoint_every_s=0,
    )
    n.run(lambda: not consumer.records)
    return n


def normalizer_registry(n: Normalizer) -> CollectorRegistry:
    registry = CollectorRegistry()
    registry.register(NormalizerCollector(n))
    return registry


def sink_registry() -> CollectorRegistry:
    registry = CollectorRegistry()
    stats = SinkStats(rows={"tob": 5}, inserts=1, insert_seconds=0.2, failing_since=1.0, last_stored=2.0)
    registry.register(SinkCollector(stats))
    return registry


# --- the metrics -------------------------------------------------------------------------


def test_normalizer_metrics_come_from_its_own_counts(tmp_path):
    n = normalizer(tmp_path)
    got = names(normalizer_registry(n))
    assert got["pmrt_normalizer_records_total"][0].value == 3
    rows = {s.labels["kind"]: s.value for s in got["pmrt_normalizer_rows_total"]}
    assert rows == dict(n.processor.emitted) and rows["trade"] == 1
    assert got["pmrt_normalizer_books"][0].value == 1
    [match] = [s for s in got["pmrt_normalizer_book_checks_total"] if s.labels["outcome"] == "match"]
    assert match.labels == {"source": "message", "state": "synced", "outcome": "match"} and match.value == 1
    assert got["pmrt_normalizer_newest_received_timestamp_seconds"][0].value == 3.0  # recv 3,000 ms
    # The lag histogram: cumulative buckets, +Inf = every record with a receive time
    buckets = got["pmrt_normalizer_receive_to_processed_seconds_bucket"]
    assert [s.labels["le"] for s in buckets][-1] == "+Inf"
    assert [s.value for s in buckets] == sorted(s.value for s in buckets) and buckets[-1].value == 3
    assert got["pmrt_normalizer_receive_to_processed_seconds_count"][0].value == 3
    # Source lag: the one price change, received at its own timestamp (the 5 ms bucket)
    lag = got["pmrt_normalizer_source_lag_seconds_bucket"]
    assert lag[0].labels["le"] == "0.005" and lag[0].value == 1
    assert got["pmrt_normalizer_source_lag_seconds_count"][0].value == 1
    assert got["pmrt_normalizer_checkpoint_saves_total"][0].value == n.saves_total >= 1
    assert got["pmrt_normalizer_checkpoint_last_bytes"][0].value == n.saves[-1]["bytes"] > 0


def test_sink_metrics_show_failing_inserts():
    got = names(sink_registry())
    assert (
        got["pmrt_sink_rows_total"][0].labels == {"table": "tob"}
        and got["pmrt_sink_rows_total"][0].value == 5
    )
    assert got["pmrt_sink_insert_failing"][0].value == 1
    assert got["pmrt_sink_failing_since_timestamp_seconds"][0].value == 1.0
    assert got["pmrt_sink_insert_seconds_count"][0].value == 1
    ok = CollectorRegistry()
    ok.register(SinkCollector(SinkStats()))
    got = names(ok)
    assert (
        got["pmrt_sink_insert_failing"][0].value == 0
        and "pmrt_sink_failing_since_timestamp_seconds" not in got
    )


def test_rules_and_dashboards_only_use_metrics_the_services_export(tmp_path):
    exported = set(names(capture_registry())) | set(names(sink_registry()))
    exported |= set(names(normalizer_registry(normalizer(tmp_path))))
    rules = monitoring.load_rules(ROOT / monitoring.RULES)
    used, records = monitoring.referenced(
        rules, monitoring.dashboard_expressions(ROOT / monitoring.DASHBOARDS)
    )
    assert records, "the dashboards use the recording rules"
    assert not {n for n in used if n.startswith("pmrt:")}, "a recording rule is used but not defined"
    assert {n for n in used if n.startswith("pmrt_")} - exported == set()


@pytest.mark.parametrize(
    ("expr", "want"),
    [
        (
            "sum by (le) (rate(pmrt_capture_delivery_seconds_bucket[5m]))",
            {"pmrt_capture_delivery_seconds_bucket"},
        ),
        ('up{job=~"capture|sink"} == 0', {"up"}),
        ("x - on (a, b) group_right max by (g, a) (y)", {"x", "y"}),
        ('count(ALERTS{alertstate="firing", alertname!="Watchdog"}) or vector(0)', {"ALERTS"}),
        (
            "time() - max(pmrt_normalizer_newest_received_timestamp_seconds) > 120",
            {"pmrt_normalizer_newest_received_timestamp_seconds"},
        ),
        ('increase(a{kind="gap"}[5m]) > 2e6 and on () b:rate1m > 0', {"a", "b:rate1m"}),
        ('m{l="has (parens) and words"} unless n', {"m", "n"}),
    ],
)
def test_metric_names_finds_only_metrics(expr, want):
    assert monitoring.metric_names(expr) == want


def test_every_alert_is_classified_for_the_chaos_test():
    assert monitoring.unclassified(monitoring.load_rules(ROOT / monitoring.RULES)) == set()


def test_scrape_targets_and_receivers_are_compose_services():
    compose = yaml.safe_load((ROOT / "compose.yaml").read_text())["services"]
    prom = yaml.safe_load((ROOT / "docker/monitoring/prometheus/prometheus.yml").read_text())
    hosts = {
        target.split(":")[0]
        for job in prom["scrape_configs"]
        for static in job["static_configs"]
        for target in static["targets"]
    }
    assert hosts - {"localhost"} <= set(compose)
    jobs = {job["job_name"] for job in prom["scrape_configs"]}
    [down] = [r for r in monitoring.load_rules(ROOT / monitoring.RULES) if r.get("alert") == "TargetDown"]
    watched = set(down["expr"].split('"')[1].split("|"))
    assert watched <= jobs
    am = yaml.safe_load((ROOT / "docker/monitoring/alertmanager/alertmanager.yml").read_text())
    urls = [w["url"] for r in am["receivers"] for w in r.get("webhook_configs", [])]
    assert urls == ["http://alertlog:9095/alerts"] and "alertlog" in compose


# --- the alert log ----------------------------------------------------------------------

PAYLOAD = {
    "receiver": "log",
    "status": "firing",
    "alerts": [
        {
            "status": "firing",
            "labels": {"alertname": "TargetDown", "job": "clickhouse", "severity": "critical"},
            "annotations": {"summary": "clickhouse has not answered Prometheus for a minute"},
            "startsAt": "2026-12-19T03:00:00Z",
            "endsAt": "0001-01-01T00:00:00Z",
            "fingerprint": "abc",
        }
    ],
}


def test_alert_log_writes_one_line_per_alert_and_rotates(tmp_path):
    log = alertlog.AlertLog(tmp_path / "alerts.jsonl", rotate_bytes=200)
    log.write(alertlog.entries(PAYLOAD, 1.0))
    [record] = [json.loads(line) for line in (tmp_path / "alerts.jsonl").read_text().splitlines()]
    assert record["alertname"] == "TargetDown" and record["labels"]["job"] == "clickhouse"
    assert record["status"] == "firing" and record["receiver"] == "log"
    log.write(alertlog.entries(PAYLOAD, 2.0))  # the file is past 200 bytes: rotated first
    assert (tmp_path / "alerts.jsonl.1").exists() and log.received == 2


def test_alert_log_serves_alertmanagers_webhook(tmp_path):
    sink = alertlog.AlertLog(tmp_path / "alerts.jsonl")
    server = ThreadingHTTPServer(("127.0.0.1", 0), alertlog.handler_for(sink))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        body = json.dumps(PAYLOAD).encode()
        request = urllib.request.Request(f"{base}/alerts", body, {"Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=5) as response:
            assert response.status == 200
        with urllib.request.urlopen(f"{base}/healthz", timeout=5) as response:
            assert json.load(response) == {"ok": True, "received": 1}
        bad = urllib.request.Request(f"{base}/alerts", b"[1, 2", {"Content-Type": "application/json"})
        with pytest.raises(urllib.error.HTTPError) as err:
            urllib.request.urlopen(bad, timeout=5)
        assert err.value.code == 400
    finally:
        server.shutdown()
    assert len((tmp_path / "alerts.jsonl").read_text().splitlines()) == 1


# --- judging the chaos test -------------------------------------------------------------


def fired(name: str, **labels: str) -> dict:
    return {"labels": {"alertname": name, **labels}, "first": 1.0, "last": 2.0, "samples": 2}


ALL_REQUIRED = [
    fired("TargetDown", job="clickhouse", severity="critical"),
    fired("SinkInsertsFailing", severity="warning"),
    fired("SourceGaps", severity="warning"),
    fired("Watchdog", severity="none"),
]
LOG = [
    {"alertname": "TargetDown", "labels": {"job": "clickhouse"}, "status": "firing"},
    {"alertname": "TargetDown", "labels": {"job": "clickhouse"}, "status": "resolved"},
]


def test_judge_passes_when_the_expected_alerts_fire_and_arrive():
    report = monitoring.judge([*ALL_REQUIRED, fired("NormalizerBehind", severity="warning")], LOG)
    assert report["ok"], report


def test_judge_fails_on_a_missing_forbidden_or_unknown_alert_or_no_delivery():
    assert not monitoring.judge(ALL_REQUIRED[1:], LOG)["ok"]  # ClickHouse's TargetDown missing
    assert not monitoring.judge([*ALL_REQUIRED, fired("CaptureDroppingRecords")], LOG)["ok"]
    assert not monitoring.judge([*ALL_REQUIRED, fired("NormalizerBehind", severity="critical")], LOG)["ok"]
    assert not monitoring.judge([*ALL_REQUIRED, fired("SomethingNew")], LOG)["ok"]
    assert not monitoring.judge(ALL_REQUIRED, LOG[:1])["ok"]  # never logged as resolved


def test_every_alert_links_to_a_runbook_section():
    headings = {
        line[3:].strip().lower()
        for line in (ROOT / "docs/runbook.md").read_text().splitlines()
        if line.startswith("## ")
    }
    for rule in monitoring.load_rules(ROOT / monitoring.RULES):
        if "alert" in rule:
            anchor = rule["annotations"]["runbook_url"].rsplit("#", 1)[1]
            assert anchor in headings, f"{rule['alert']}: no '## ' heading for #{anchor}"
