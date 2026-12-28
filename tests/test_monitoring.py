"""The monitoring: metrics read at scrape time, rules and dashboards that only use metrics
the services export, the alert log, and how the chaos test judges what fired."""

from __future__ import annotations

import json
import re
import threading
import urllib.request
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import ClassVar

import pytest
import yaml
from prometheus_client import CollectorRegistry

from pmrt import alertlog, backup, monitoring, verify_live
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
    m.frames("c000", 1, 120, 1_797_979_200_000_000_000)
    m.opened("c000")
    m.closed("c000", "1006 abnormal")
    m.delivered(Session("c000").data(b"x", recv_ns=1))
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


def backup_registry() -> CollectorRegistry:
    registry = CollectorRegistry()
    registry.register(backup.Service(None))
    return registry


def verifier_registry(tmp_path) -> CollectorRegistry:
    registry = CollectorRegistry()
    registry.register(verify_live.Service(verify_live.Results(tmp_path / "checks.jsonl")))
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
    assert got["pmrt_normalizer_receive_to_delivered_seconds_count"][0].value == 3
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
    exported |= set(names(normalizer_registry(normalizer(tmp_path)))) | set(names(backup_registry()))
    exported |= set(names(verifier_registry(tmp_path)))
    rules = monitoring.load_rules(ROOT / monitoring.RULES)
    used, records = monitoring.referenced(
        rules, monitoring.dashboard_expressions(ROOT / monitoring.DASHBOARDS)
    )
    assert records, "the dashboards use the recording rules"
    assert not {n for n in used if n.startswith("pmrt:")}, "a recording rule is used but not defined"
    assert {n for n in used if n.startswith("pmrt_")} - exported == set()


def test_links_pass_market_ids_as_text():
    """A data link reads each field it names by its displayed value: a field shown as a
    number (Grafana's default unit) would put "8.6e+50 Sept" in the link, not the 0x… id."""
    linked = 0
    for path in sorted((ROOT / monitoring.DASHBOARDS).glob("*.json")):
        for panel in json.loads(path.read_text())["panels"]:
            config = panel.get("fieldConfig", {})
            units = {
                o["matcher"]["options"]: p["value"]
                for o in config.get("overrides", [])
                if o["matcher"]["id"] == "byName"
                for p in o["properties"]
                if p["id"] == "unit"
            }
            urls = [
                link["url"]
                for o in config.get("overrides", [])
                for p in o["properties"]
                if p["id"] == "links"
                for link in p["value"]
            ] + [link["url"] for link in config.get("defaults", {}).get("links", [])]
            for url in urls:
                for field in re.findall(r"\$\{__data\.fields\.(\w+)\}", url):
                    assert units.get(field) == "string", f"{path.name} {panel['title']}: {field} in {url}"
                    linked += 1
    assert linked, "the Markets table links each market by its id"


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
    prometheus = ROOT / "docker/monitoring/prometheus"
    prom = yaml.safe_load((prometheus / "prometheus.yml").read_text())
    assert prom["scrape_config_files"] == ["/etc/prometheus/lanes/*.yml"]
    [down] = [r for r in monitoring.load_rules(ROOT / monitoring.RULES) if r.get("alert") == "TargetDown"]
    watched = set(down["expr"].split('"')[1].split("|"))
    lane_dirs = sorted(d.name for d in (prometheus / "lanes").iterdir())
    assert lane_dirs == ["1", "2"]  # the LANES values compose.yaml can mount
    for count in lane_dirs:  # what Prometheus scrapes with that many lanes
        jobs = list(prom["scrape_configs"])
        for path in sorted((prometheus / "lanes" / count).glob("*.yml")):
            jobs += yaml.safe_load(path.read_text())["scrape_configs"]
        statics = [static for job in jobs for static in job["static_configs"]]
        hosts = {target.split(":")[0] for static in statics for target in static["targets"]}
        assert hosts - {"localhost"} <= set(compose)
        assert watched <= {job["job_name"] for job in jobs}
        lanes_seen = {
            static["labels"]["lane"]
            for job in jobs
            if job["job_name"] in ("capture", "normalizer")
            for static in job["static_configs"]
        }
        assert lanes_seen == {str(i) for i in range(int(count))}
    am = yaml.safe_load((ROOT / "docker/monitoring/alertmanager/alertmanager.yml").read_text())
    hooks = {r["name"]: w for r in am["receivers"] for w in r.get("webhook_configs", [])}
    assert "alertlog" in compose and {name: w["url"] for name, w in hooks.items()} == {
        "log": "http://alertlog:9095/alerts",
        "heartbeat": "http://alertlog:9095/heartbeat",
    }
    # One heartbeat a minute: Alertmanager skips a repeat that comes a moment too early, so
    # repeating has to be allowed sooner than the groups are flushed
    [watchdog] = [r for r in am["route"]["routes"] if r["receiver"] == "heartbeat"]
    assert (watchdog["group_interval"], watchdog["repeat_interval"]) == ("1m", "30s")
    assert hooks["heartbeat"]["send_resolved"] is False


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


# --- the dead man's switch ------------------------------------------------------------------

WATCHDOG = {
    "receiver": "heartbeat",
    "alerts": [{"status": "firing", "labels": {"alertname": "Watchdog", "severity": "none"}}],
}


class FakeCheck(BaseHTTPRequestHandler):
    """Stands in for healthchecks.io: counts the requests to /ping/<id>, answers ``answer``."""

    answer: ClassVar[tuple[int, bytes]] = (200, b"OK")
    paths: ClassVar[list[str]] = []

    def log_message(self, *args: object) -> None:
        pass

    def do_GET(self) -> None:
        cls = type(self)
        cls.paths.append(self.path)
        self.send_response(cls.answer[0])
        self.send_header("Content-Length", str(len(cls.answer[1])))
        self.end_headers()
        self.wfile.write(cls.answer[1])


def serve(handler: type[BaseHTTPRequestHandler]) -> tuple[ThreadingHTTPServer, str]:
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, f"http://127.0.0.1:{server.server_address[1]}"


def test_only_a_firing_watchdog_reaches_the_outside_check():
    check = type("Check", (FakeCheck,), {"paths": []})
    server, base = serve(check)
    try:
        heartbeat = alertlog.Heartbeat(f"{base}/ping/secret-id")
        [firing] = alertlog.entries(WATCHDOG, 1.0)
        assert heartbeat.beat([firing]) and check.paths == ["/ping/secret-id"]
        # Nothing to pass on, and nothing wrong either
        assert heartbeat.beat([{**firing, "status": "resolved"}])
        assert heartbeat.beat(alertlog.entries(PAYLOAD, 1.0))
        assert len(check.paths) == 1 and heartbeat.counts() == {"sent": 1, "failed": 0}
    finally:
        server.shutdown()


@pytest.mark.parametrize(
    ("answer", "why"),
    [((404, b"not found"), "HTTP 404"), ((200, b"OK (not found)"), "OK (not found)"), (None, "URLError")],
)
def test_a_heartbeat_that_fails_is_counted_and_never_shows_its_url(caplog, answer, why):
    check = type("Check", (FakeCheck,), {"paths": [], "answer": answer})
    server, base = serve(check)
    if answer is None:  # nothing listens
        server.shutdown()
        server.server_close()
    try:
        heartbeat = alertlog.Heartbeat(f"{base}/ping/secret-id")
        assert not heartbeat.beat(alertlog.entries(WATCHDOG, 1.0))
        assert heartbeat.counts() == {"sent": 0, "failed": 1}
        assert why in caplog.text and "secret-id" not in caplog.text and base not in caplog.text
    finally:
        if answer is not None:
            server.shutdown()
    with pytest.raises(ValueError, match="must be http") as err:
        alertlog.Heartbeat("hc-ping.example/secret-id")
    assert "secret-id" not in str(err.value)


def test_alertmanager_hears_when_the_outside_check_did_not(tmp_path):
    """A 502 makes Alertmanager try again and count a failure, so AlertsNotDelivered fires."""
    check = type("Check", (FakeCheck,), {"paths": []})
    check_server, check_base = serve(check)
    sink = alertlog.AlertLog(tmp_path / "alerts.jsonl")
    heartbeat = alertlog.Heartbeat(f"{check_base}/ping/x")
    server, base = serve(alertlog.handler_for(sink, None, heartbeat))
    unset, unset_base = serve(alertlog.handler_for(sink))
    try:

        def post(to: str) -> int:
            body = json.dumps(WATCHDOG).encode()
            request = urllib.request.Request(f"{to}/heartbeat", body, {"Content-Type": "application/json"})
            try:
                with urllib.request.urlopen(request, timeout=5) as response:
                    return response.status
            except urllib.error.HTTPError as exc:
                return exc.code

        assert post(base) == 200
        check.answer = (503, b"")
        assert post(base) == 502
        assert post(unset_base) == 200  # no HEARTBEAT_URL: nothing to pass on, and no alert about it
        with urllib.request.urlopen(f"{base}/healthz", timeout=5) as response:
            assert json.load(response)["heartbeat"] == {"sent": 1, "failed": 1}
    finally:
        for s in (check_server, server, unset):
            s.shutdown()
    assert sink.received == 0  # heartbeats aren't alerts: the log stays readable


def test_chaos_heartbeats_may_not_go_quiet_for_the_checks_period():
    def line(second: int) -> str:
        at = datetime.fromtimestamp(second, UTC).strftime("%d/%b/%Y %H:%M:%S")
        return f'172.18.0.9 - - [{at}] "GET / HTTP/1.1" 200 -'

    start = 1_766_100_000
    noise = "Serving HTTP on 0.0.0.0 port 8000 (http://0.0.0.0:8000/) ..."
    beats = [line(start + s) for s in range(-30, 600, 60)]
    report = monitoring.judge_heartbeat([noise, *beats], start, start + 600)
    assert report == {"heartbeats": 10, "seconds": 600, "longest_silence_s": 60, "ok": True}
    without = [b for i, b in enumerate(beats) if i not in (4, 5)]  # two missed in a row
    late = monitoring.judge_heartbeat(without, start, start + 600)
    assert late["longest_silence_s"] == 180 and not late["ok"]
    assert not monitoring.judge_heartbeat([noise], start, start + 60)["ok"]


# --- alerts to a phone through ntfy -------------------------------------------------------

RECORD = alertlog.entries(
    {
        "receiver": "log",
        "alerts": [
            {
                "status": "firing",
                "labels": {"alertname": "TargetDown", "job": "clickhouse", "severity": "critical"},
                "annotations": {
                    "summary": "clickhouse has not answered Prometheus for a minute",
                    "runbook_url": "https://example.org/runbook.md#targetdown",
                },
            }
        ],
    },
    1.0,
)[0]


def test_ntfy_messages_say_what_fired_and_open_the_runbook():
    firing = alertlog.ntfy_message(RECORD, "the-topic")
    assert firing == {
        "topic": "the-topic",
        "title": "Critical: TargetDown",
        "message": "clickhouse has not answered Prometheus for a minute\njob=clickhouse",
        "priority": 5,
        "tags": ["rotating_light"],
        "click": "https://example.org/runbook.md#targetdown",
    }
    resolved = alertlog.ntfy_message({**RECORD, "status": "resolved"}, "the-topic")
    assert resolved["title"] == "Resolved: TargetDown" and resolved["priority"] == 3
    assert resolved["tags"] == ["white_check_mark"]
    warning = alertlog.ntfy_message({**RECORD, "severity": "warning", "runbook_url": None}, "t")
    assert warning["priority"] == 4 and warning["tags"] == ["warning"] and "click" not in warning
    assert alertlog.ntfy_message({**RECORD, "alertname": "Watchdog", "severity": "none"}, "t") is None


class FakeNtfy(BaseHTTPRequestHandler):
    """Takes ntfy's JSON publish (POST /); answers 503 to the first ``failures`` requests."""

    failures = 0
    bodies: ClassVar[list[dict]] = []

    def log_message(self, *args: object) -> None:
        pass

    def do_POST(self) -> None:
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        cls = type(self)
        if self.path != "/" or self.headers["Content-Type"] != "application/json":
            self.send_error(400)
            return
        if cls.failures > 0:
            cls.failures -= 1
            self.send_error(503)
            return
        cls.bodies.append(body)
        self.send_response(200)
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"{}")


def fake_ntfy(failures: int = 0) -> tuple[ThreadingHTTPServer, type[FakeNtfy]]:
    handler = type("Fake", (FakeNtfy,), {"failures": failures, "bodies": []})
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, handler


def test_ntfy_sends_in_the_background_and_retries():
    server, handler = fake_ntfy(failures=2)
    try:
        url = f"http://127.0.0.1:{server.server_address[1]}"
        notifier = alertlog.Ntfy("the-topic", url, first_wait_s=0.01)
        notifier.notify([RECORD, {**RECORD, "alertname": "Watchdog", "severity": "none"}])
        notifier.queue.join()
        assert [b["title"] for b in handler.bodies] == ["Critical: TargetDown"]  # the Watchdog stays out
        assert handler.bodies[0]["topic"] == "the-topic"
        assert notifier.counts() == {"sent": 1, "failed": 0, "dropped": 0, "queued": 0}

        handler.failures = 99  # ntfy down: give up after the attempts, count it, carry on
        down = alertlog.Ntfy("the-topic", url, attempts=3, first_wait_s=0.01)
        down.notify([RECORD])
        down.queue.join()
        assert down.counts()["failed"] == 1 and down.counts()["sent"] == 0
    finally:
        server.shutdown()
    with pytest.raises(ValueError, match="http"):
        alertlog.Ntfy("t", "file:///etc/passwd")


def test_alert_log_sends_each_alert_on_to_ntfy_too(tmp_path):
    ntfy, handler = fake_ntfy()
    notifier = alertlog.Ntfy("the-topic", f"http://127.0.0.1:{ntfy.server_address[1]}", first_wait_s=0.01)
    sink = alertlog.AlertLog(tmp_path / "alerts.jsonl")
    server = ThreadingHTTPServer(("127.0.0.1", 0), alertlog.handler_for(sink, notifier))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        payload = json.dumps(PAYLOAD).encode()
        request = urllib.request.Request(f"{base}/alerts", payload, {"Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=5) as response:
            assert response.status == 200
        notifier.queue.join()
        with urllib.request.urlopen(f"{base}/healthz", timeout=5) as response:
            health = json.load(response)
    finally:
        server.shutdown()
        ntfy.shutdown()
    assert health == {"ok": True, "received": 1, "ntfy": {"sent": 1, "failed": 0, "dropped": 0, "queued": 0}}
    assert [b["title"] for b in handler.bodies] == ["Critical: TargetDown"]
    assert len((tmp_path / "alerts.jsonl").read_text().splitlines()) == 1


def test_phone_check_reads_the_topic_back_and_wants_the_outage_both_ways():
    firing = alertlog.ntfy_message(RECORD, "t")
    resolved = alertlog.ntfy_message({**RECORD, "status": "resolved"}, "t")

    class Topic(BaseHTTPRequestHandler):
        def log_message(self, *args: object) -> None:
            pass

        def do_GET(self) -> None:
            assert self.path == "/pmrt-chaos-1/json?poll=1&since=1766100000"
            lines = [{"event": "open"}, {"event": "message", **firing}, {"event": "message", **resolved}]
            body = "".join(json.dumps(line) + "\n" for line in lines).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Topic)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        url = f"http://127.0.0.1:{server.server_address[1]}"
        messages = monitoring.ntfy_messages(url, "pmrt-chaos-1", 1766100000.4)
    finally:
        server.shutdown()
    report = monitoring.judge_phone(messages, lanes=0)
    assert report == {
        "messages": 2,
        "titles": {"Critical: TargetDown": 1, "Resolved: TargetDown": 1},
        "delivery": {"clickhouse firing": True, "clickhouse resolved": True},
        "ok": True,
    }
    assert not monitoring.judge_phone(messages[:1], lanes=0)["ok"]  # never resolved on the phone


def test_phone_check_wants_each_lanes_outage():
    def message(title, labels):
        return {"title": title, "message": f"it has not answered Prometheus for a minute\n{labels}"}

    down = ["instance=clickhouse:9363 job=clickhouse"]
    down += [f"instance=x job={job} lane={lane}" for lane in "01" for job in ("capture", "normalizer")]
    messages = [message(f"{status}: TargetDown", d) for d in down for status in ("Critical", "Resolved")]
    assert monitoring.judge_phone(messages, lanes=2)["ok"]
    missing = monitoring.judge_phone(messages[:-1], lanes=2)["delivery"]
    assert [k for k, arrived in missing.items() if not arrived] == ["normalizer 1 resolved"]


# --- judging the chaos test -------------------------------------------------------------


def fired(name: str, **labels: str) -> dict:
    return {"labels": {"alertname": name, **labels}, "first": 1.0, "last": 2.0, "samples": 2}


def lane_down(lane: str) -> list[dict]:
    return [fired("TargetDown", job=job, lane=lane, severity="critical") for job in ("capture", "normalizer")]


ALL_REQUIRED = [
    fired("TargetDown", job="clickhouse", severity="critical"),
    fired("SinkInsertsFailing", severity="warning"),
    fired("Watchdog", severity="none"),
    fired("SourceGaps", lane="0", severity="warning"),
    *lane_down("0"),
]
LOG = [
    {"alertname": a["labels"]["alertname"], "labels": a["labels"], "status": status}
    for status in ("firing", "resolved")
    for a in (*ALL_REQUIRED, *lane_down("1"))
]


def test_judge_passes_when_the_expected_alerts_fire_and_arrive():
    report = monitoring.judge([*ALL_REQUIRED, fired("NormalizerBehind", severity="warning")], LOG)
    assert report["ok"], report


def test_judge_wants_every_lanes_alerts_with_two_lanes():
    both = [*ALL_REQUIRED, *lane_down("1"), fired("SourceGaps", lane="1", severity="warning")]
    assert monitoring.judge(both, LOG, lanes=2)["ok"]
    report = monitoring.judge(ALL_REQUIRED, LOG, lanes=2)
    assert report["required_missing"] == [
        {"alertname": "TargetDown", "job": "capture", "lane": "1"},
        {"alertname": "TargetDown", "job": "normalizer", "lane": "1"},
        {"alertname": "SourceGaps", "lane": "1"},
    ]
    quiet = [r for r in LOG if (r["labels"].get("lane"), r["status"]) != ("1", "resolved")]
    assert not monitoring.judge(both, quiet, lanes=2)["ok"]  # lane 1 never logged as resolved


def test_judge_fails_on_a_missing_forbidden_or_unknown_alert_or_no_delivery():
    assert not monitoring.judge(ALL_REQUIRED[1:], LOG)["ok"]  # ClickHouse's TargetDown missing
    assert not monitoring.judge([*ALL_REQUIRED, fired("CaptureDroppingRecords")], LOG)["ok"]
    assert not monitoring.judge([*ALL_REQUIRED, fired("NormalizerBehind", severity="critical")], LOG)["ok"]
    assert not monitoring.judge([*ALL_REQUIRED, fired("SomethingNew")], LOG)["ok"]
    firing_only = [r for r in LOG if r["status"] == "firing"]
    assert not monitoring.judge(ALL_REQUIRED, firing_only)["ok"]  # never logged as resolved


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


def test_every_alert_fires_in_a_unit_test():
    tests = yaml.safe_load((ROOT / "docker/monitoring/prometheus/tests/pmrt.test.yml").read_text())["tests"]
    checks = [check for test in tests for check in test.get("alert_rule_test", [])]
    alerts = {rule["alert"] for rule in monitoring.load_rules(ROOT / monitoring.RULES) if "alert" in rule}
    assert not alerts - {check["alertname"] for check in checks if check["exp_alerts"]}


# --- the ClickHouse dashboards, through Grafana ----------------------------------------


def test_substitute_fills_in_variables_and_leaves_the_plugins_macros():
    sql = "WHERE market = ${market:singlequote} AND ts > toUnixTimestamp64Milli($__fromTime_ms) AND $other"
    out = monitoring.substitute(sql, {"market": "0xab'c"})
    assert out == "WHERE market = '0xab\\'c' AND ts > toUnixTimestamp64Milli($__fromTime_ms) AND $other"
    assert monitoring.substitute("$market ${market}", {"market": "m"}) == "m m"
    with pytest.raises(ValueError, match="csv"):
        monitoring.substitute("${market:csv}", {"market": "m"})


class FakeGrafana(BaseHTTPRequestHandler):
    """Answers health checks and /api/ds/query: two rows for every query, except none for
    queries naming ``empty`` (for the market ``only_for``, if there is one) and an HTTP 400 for
    queries naming ``broken``."""

    sql_seen: ClassVar[list[str]] = []
    empty = "never matches"
    only_for = ""
    broken = "never matches"

    def log_message(self, *args: object) -> None:
        pass

    def answer(self, status: int, body: dict) -> None:
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self) -> None:
        if self.path == "/api/health":
            self.answer(200, {"database": "ok"})
            return
        ok = self.path == "/api/datasources/uid/clickhouse/health" and self.headers["Authorization"] == AUTH
        self.answer(200 if ok else 404, {"status": "OK" if ok else "ERROR"})

    def do_POST(self) -> None:
        query = json.loads(self.rfile.read(int(self.headers["Content-Length"])))["queries"][0]
        sql = query["rawSql"]
        self.sql_seen.append(sql)
        if self.broken in sql:
            self.answer(400, {"results": {"A": {"error": "Code: 47. Unknown identifier", "status": 400}}})
            return
        empty = self.empty in sql and self.only_for in sql
        values = [] if empty else [["0xm1", "0xm2"], ["Question 1", "Question 2"]]
        self.answer(200, {"results": {"A": {"status": 200, "frames": [{"data": {"values": values}}]}}})


AUTH = "Basic YWRtaW46c2VjcmV0"  # admin:secret


def fake_grafana(**behaviour: str) -> tuple[ThreadingHTTPServer, str]:
    handler = type("Fake", (FakeGrafana,), {"sql_seen": [], **behaviour})
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, f"http://127.0.0.1:{server.server_address[1]}"


def test_dashboards_check_runs_every_clickhouse_query_with_the_first_option_picked():
    server, base = fake_grafana()
    try:
        report = monitoring.check_dashboards(base, AUTH, ROOT / monitoring.DASHBOARDS, require_rows=True)
    finally:
        server.shutdown()
    assert report["ok"] and report["datasource_health"] == "OK" and report["failed"] == []
    markets = report["dashboards"]["Markets"]
    board = json.loads((ROOT / monitoring.DASHBOARDS / "pmrt-markets.json").read_text())
    sql_targets = [t for p in board["panels"] for t in p.get("targets", []) if "rawSql" in t]
    assert len(markets) == len(sql_targets) + 1  # and the drop-down's own query
    assert all(q["rows"] == 2 for q in markets.values())
    sent = server.RequestHandlerClass.sql_seen
    assert not any("${market" in sql for sql in sent)  # every panel got the first option
    assert sum("'0xm1'" in sql for sql in sent) == sum(
        "${market:singlequote}" in t["rawSql"] for t in sql_targets
    )
    assert "Prometheus" not in json.dumps(report)  # the overview board has no ClickHouse queries


def test_dashboards_check_fails_on_an_error_or_with_require_rows_on_an_empty_panel():
    server, base = fake_grafana(empty="pm.depth_1m", broken="arrayStringConcat")
    try:
        lenient = monitoring.check_dashboards(base, AUTH, ROOT / monitoring.DASHBOARDS, require_rows=False)
        strict = monitoring.check_dashboards(base, AUTH, ROOT / monitoring.DASHBOARDS, require_rows=True)
    finally:
        server.shutdown()
    assert lenient["failed"] == ["Markets: #9 About this market"]
    assert "Unknown identifier" in lenient["dashboards"]["Markets"]["#9 About this market"]["error"]
    assert not strict["ok"]
    assert sorted(f for f in strict["failed"] if "no rows" in f) == [
        "Markets: #12 Spread (no rows)",
        "Markets: #13 Liquidity within 5¢ of the mid (no rows)",
    ]


def test_a_panel_thats_empty_for_the_busiest_market_is_tried_with_the_next():
    server, base = fake_grafana(empty="spread IS NOT NULL", only_for="'0xm1'")
    try:
        report = monitoring.check_dashboards(base, AUTH, ROOT / monitoring.DASHBOARDS, require_rows=True)
        lenient = monitoring.check_dashboards(base, AUTH, ROOT / monitoring.DASHBOARDS, require_rows=False)
    finally:
        server.shutdown()
    assert report["ok"]
    markets = report["dashboards"]["Markets"]
    spread = markets.pop("#12 Spread")
    assert spread["rows"] == 2 and spread["options_tried"] == 2
    assert not any("options_tried" in query for query in markets.values())
    assert lenient["ok"] and lenient["dashboards"]["Markets"]["#12 Spread"]["rows"] == 0  # asked once


def test_dashboards_check_waits_for_grafana_to_start():
    class Starting(FakeGrafana):
        health_calls = 0

        def do_GET(self) -> None:
            if self.path == "/api/health":
                type(self).health_calls += 1
                if type(self).health_calls == 1:  # still starting: the connection is cut
                    self.connection.shutdown(2)
                    return
                if type(self).health_calls == 2:
                    self.answer(503, {"database": "starting"})
                    return
            super().do_GET()

    server = ThreadingHTTPServer(("127.0.0.1", 0), Starting)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        monitoring.wait_for_grafana(base, AUTH, timeout_s=10, every_s=0.01)
        assert Starting.health_calls == 3
        with pytest.raises(RuntimeError, match="health check"):
            monitoring.wait_for_grafana("http://127.0.0.1:9", AUTH, timeout_s=0.05, every_s=0.01)
    finally:
        server.shutdown()
