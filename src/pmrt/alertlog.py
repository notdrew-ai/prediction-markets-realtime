"""The platform's own alert receiver: Alertmanager's webhook, written to a log and,
when ``NTFY_TOPIC`` is set, sent to a phone through ntfy.

Alertmanager sends every notification here. Each alert becomes one line in the
service's output (``docker compose logs alertlog``) and one JSON line in a file, which
the chaos test reads to check that the alerts it caused arrived. Listens on the Docker
network only; nothing is published to the host.

With ``NTFY_TOPIC`` set, each critical or warning alert, firing or resolved, also goes to
that topic on ntfy (https://ntfy.sh, or ``NTFY_URL``), whose phone app shows it as a
notification that opens the alert's runbook section. Sending happens on a background
thread with retries, so a slow or failing ntfy never holds up the log. The topic name is
the only key to the topic, so it is never logged.

With ``HEARTBEAT_URL`` set, this is also the last step of a dead man's switch. Alertmanager
sends the always-firing Watchdog to ``/heartbeat`` every minute, and each one becomes a
request to that URL, a check at an outside service (healthchecks.io). When the requests
stop, because the host, Docker, Prometheus, Alertmanager or this service is down, that
service raises the alarm: nothing on a dead host could. The URL is the check's only key,
so it is never logged either.

    python -m pmrt.alertlog --port 9095 --out /var/log/pmrt/alerts.jsonl
"""

from __future__ import annotations

import argparse
import contextlib
import json
import logging
import os
import queue
import sys
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

log = logging.getLogger("pmrt.alertlog")

MAX_BODY = 1 << 20  # Alertmanager batches are a few KB; anything this big isn't one
ROTATE_BYTES = 50 << 20  # keep at most ~100 MB: the file and one older copy
NTFY_URL = "https://ntfy.sh"
# ntfy priorities: 5 (max) rings through on most phones, 4 (high) is a normal alert, and a
# resolved alert is an ordinary notification (3). Alerts with any other severity (the
# Watchdog's "none") stay in the log only.
PRIORITY = {"critical": 5, "warning": 4}
RESOLVED_PRIORITY = 3


def entries(payload: dict[str, Any], received: float) -> list[dict[str, Any]]:
    """One record per alert in an Alertmanager webhook payload."""
    out = []
    for alert in payload.get("alerts") or []:
        labels = alert.get("labels") or {}
        out.append(
            {
                "received_unix": round(received, 3),
                "status": alert.get("status"),
                "alertname": labels.get("alertname"),
                "severity": labels.get("severity"),
                "labels": labels,
                "summary": (alert.get("annotations") or {}).get("summary"),
                "runbook_url": (alert.get("annotations") or {}).get("runbook_url"),
                "starts_at": alert.get("startsAt"),
                "ends_at": alert.get("endsAt"),
                "fingerprint": alert.get("fingerprint"),
                "receiver": payload.get("receiver"),
            }
        )
    return out


class AlertLog:
    """Appends records to ``path`` (rotating it past ``rotate_bytes``) and logs each one."""

    def __init__(self, path: Path | None, rotate_bytes: int = ROTATE_BYTES) -> None:
        self.path = path
        self.rotate_bytes = rotate_bytes
        self.lock = threading.Lock()
        self.received = 0
        if path is not None:
            path.parent.mkdir(parents=True, exist_ok=True)

    def write(self, records: list[dict[str, Any]]) -> None:
        for r in records:
            others = {k: v for k, v in sorted(r["labels"].items()) if k not in ("alertname", "severity")}
            log.warning(
                "%s %s [%s] %s: %s",
                (r["status"] or "?").upper(),
                r["alertname"],
                r["severity"],
                " ".join(f"{k}={v}" for k, v in others.items()) or "-",
                r["summary"],
            )
        if self.path is None:
            return
        with self.lock:
            if self.path.exists() and self.path.stat().st_size > self.rotate_bytes:
                os.replace(self.path, self.path.with_name(self.path.name + ".1"))
            with self.path.open("a") as out:
                for r in records:
                    out.write(json.dumps(r, sort_keys=True) + "\n")
            self.received += len(records)


def ntfy_message(record: dict[str, Any], topic: str) -> dict[str, Any] | None:
    """The ntfy JSON for one alert record, or None for an alert that stays in the log."""
    severity = record.get("severity")
    if severity not in PRIORITY:
        return None
    resolved = record.get("status") == "resolved"
    labels = record.get("labels") or {}
    others = {k: v for k, v in sorted(labels.items()) if k not in ("alertname", "severity")}
    lines = [record.get("summary") or str(record.get("alertname"))]
    if others:
        lines.append(" ".join(f"{k}={v}" for k, v in others.items()))
    tag = "white_check_mark" if resolved else "rotating_light" if severity == "critical" else "warning"
    message = {
        "topic": topic,
        "title": f"{'Resolved' if resolved else severity.capitalize()}: {record.get('alertname')}",
        "message": "\n".join(lines),
        "priority": RESOLVED_PRIORITY if resolved else PRIORITY[severity],
        "tags": [tag],
    }
    if record.get("runbook_url"):
        message["click"] = record["runbook_url"]
    return message


class Ntfy:
    """Sends alert records to a ntfy topic from a background thread. Each message is tried
    up to ``attempts`` times, waiting 2, 4, 8... seconds between tries; what still fails
    is logged and counted, and the queue drops messages past ``max_queued``."""

    def __init__(
        self,
        topic: str,
        url: str = NTFY_URL,
        *,
        attempts: int = 5,
        first_wait_s: float = 2.0,
        timeout_s: float = 10.0,
        max_queued: int = 1000,
    ) -> None:
        if not url.startswith(("https://", "http://")):
            raise ValueError(f"NTFY_URL must be http(s), not {url!r}")
        self.topic = topic
        self.url = url.rstrip("/")
        self.attempts = attempts
        self.first_wait_s = first_wait_s
        self.timeout_s = timeout_s
        self.queue: queue.Queue[dict[str, Any]] = queue.Queue(maxsize=max_queued)
        self.sent = 0
        self.failed = 0
        self.dropped = 0
        threading.Thread(target=self._run, name="ntfy", daemon=True).start()

    def notify(self, records: list[dict[str, Any]]) -> None:
        for record in records:
            message = ntfy_message(record, self.topic)
            if message is None:
                continue
            try:
                self.queue.put_nowait(message)
            except queue.Full:
                self.dropped += 1
                log.error("ntfy queue full: dropped %s", message["title"])

    def counts(self) -> dict[str, int]:
        queued = self.queue.qsize()
        return {"sent": self.sent, "failed": self.failed, "dropped": self.dropped, "queued": queued}

    def _run(self) -> None:
        while True:
            message = self.queue.get()
            try:
                self._send(message)
            finally:
                self.queue.task_done()

    def _send(self, message: dict[str, Any]) -> None:
        wait = self.first_wait_s
        for attempt in range(1, self.attempts + 1):
            request = urllib.request.Request(  # noqa: S310 (scheme checked in __init__)
                self.url,
                data=json.dumps(message).encode(),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            try:
                with urllib.request.urlopen(request, timeout=self.timeout_s) as response:  # noqa: S310
                    response.read()
            except (OSError, ValueError) as exc:  # refused, timed out, or an HTTP error (429, 5xx)
                if attempt == self.attempts:
                    self.failed += 1
                    log.error("couldn't send %s to ntfy after %d tries: %s", message["title"], attempt, exc)
                    return
                time.sleep(wait)
                wait *= 2
            else:
                self.sent += 1
                return


class Heartbeat:
    """Passes the Watchdog on to a check outside this host, once per notification. A failed
    request is Alertmanager's to retry and count (its AlertsNotDelivered alert), so there
    are no retries here."""

    def __init__(self, url: str, *, timeout_s: float = 10.0) -> None:
        if not url.startswith(("https://", "http://")):
            raise ValueError("HEARTBEAT_URL must be http(s)")  # never show the URL itself
        self.url = url
        self.timeout_s = timeout_s
        self.sent = 0
        self.failed = 0

    def beat(self, records: list[dict[str, Any]]) -> bool:
        """True unless a firing Watchdog couldn't be passed on."""
        if not any(r.get("alertname") == "Watchdog" and r.get("status") == "firing" for r in records):
            return True
        try:
            with urllib.request.urlopen(self.url, timeout=self.timeout_s) as response:  # noqa: S310
                answer = response.read(200).decode(errors="replace").strip()
            # healthchecks.io has answered some refusals with a 200: "OK (not found)", "OK (rate limited)"
            problem = answer if "not found" in answer or "rate limited" in answer else None
        except urllib.error.HTTPError as exc:
            problem = f"HTTP {exc.code}"
        except (OSError, ValueError) as exc:  # refused, no route, timed out
            problem = type(exc).__name__
        if problem is None:
            self.sent += 1
            return True
        self.failed += 1
        log.error("couldn't reach the heartbeat check (URL not shown): %s", problem)
        return False

    def counts(self) -> dict[str, int]:
        return {"sent": self.sent, "failed": self.failed}


def handler_for(
    sink: AlertLog, notifier: Ntfy | None = None, heartbeat: Heartbeat | None = None
) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            if self.path not in ("/alerts", "/heartbeat"):
                self.send_error(404)
                return
            length = int(self.headers.get("Content-Length") or 0)
            if not 0 < length <= MAX_BODY:
                self.send_error(413 if length > MAX_BODY else 400)
                return
            try:
                payload = json.loads(self.rfile.read(length))
                records = entries(payload, time.time())
            except (ValueError, AttributeError, TypeError):
                self.send_error(400, "not an Alertmanager webhook payload")
                return
            if self.path == "/heartbeat":
                if heartbeat is not None and not heartbeat.beat(records):
                    self.send_error(502, "the heartbeat check didn't take it")  # Alertmanager tries again
                    return
            else:
                sink.write(records)
                if notifier is not None:
                    notifier.notify(records)
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_GET(self) -> None:
            if self.path != "/healthz":
                self.send_error(404)
                return
            health: dict[str, Any] = {"ok": True, "received": sink.received}
            if notifier is not None:
                health["ntfy"] = notifier.counts()
            if heartbeat is not None:
                health["heartbeat"] = heartbeat.counts()
            body = json.dumps(health).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: Any) -> None:
            pass  # one line per alert is logged above; the access log adds nothing

    return Handler


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--host", default="0.0.0.0")  # noqa: S104 (the container network)
    parser.add_argument("--port", type=int, default=int(os.environ.get("ALERTLOG_PORT", "9095")))
    parser.add_argument("--out", type=Path, default=Path(os.environ.get("ALERTLOG_PATH", "alerts.jsonl")))
    parser.add_argument(
        "--health", action="store_true", help="print the running alert log's counts and exit (docker exec)"
    )
    args = parser.parse_args(argv)
    if args.health:
        with urllib.request.urlopen(f"http://127.0.0.1:{args.port}/healthz", timeout=5) as response:
            print(response.read().decode())
        return 0
    logging.basicConfig(
        level="INFO", format="%(asctime)s %(levelname)s %(name)s %(message)s", stream=sys.stdout
    )
    topic = os.environ.get("NTFY_TOPIC", "").strip()
    notifier = Ntfy(topic, os.environ.get("NTFY_URL") or NTFY_URL) if topic else None
    check = os.environ.get("HEARTBEAT_URL", "").strip()
    heartbeat = Heartbeat(check) if check else None
    server = ThreadingHTTPServer((args.host, args.port), handler_for(AlertLog(args.out), notifier, heartbeat))
    log.info(
        "listening on %s:%d, writing %s%s%s",
        args.host,
        args.port,
        args.out,
        f", and sending to ntfy at {notifier.url} (topic not shown)" if notifier else "",
        ", with a heartbeat to an outside check (URL not shown)"
        if heartbeat
        else "; no HEARTBEAT_URL, so nothing outside this host would notice it die",
    )
    with contextlib.suppress(KeyboardInterrupt):
        server.serve_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
