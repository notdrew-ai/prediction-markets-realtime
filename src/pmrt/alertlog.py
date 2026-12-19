"""The platform's own alert receiver: Alertmanager's webhook, written to a log.

Until a phone or email channel is chosen, Alertmanager sends every notification here.
Each alert becomes one line in the service's output (``docker compose logs alertlog``)
and one JSON line in a file, which the chaos test reads to check that the alerts it
caused arrived. Listens on the Docker network only; nothing is published to the host.

    python -m pmrt.alertlog --port 9095 --out /var/log/pmrt/alerts.jsonl
"""

from __future__ import annotations

import argparse
import contextlib
import json
import logging
import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

log = logging.getLogger("pmrt.alertlog")

MAX_BODY = 1 << 20  # Alertmanager batches are a few KB; anything this big isn't one
ROTATE_BYTES = 50 << 20  # keep at most ~100 MB: the file and one older copy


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


def handler_for(sink: AlertLog) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            if self.path != "/alerts":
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
            sink.write(records)
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_GET(self) -> None:
            if self.path != "/healthz":
                self.send_error(404)
                return
            body = json.dumps({"ok": True, "received": sink.received}).encode()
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
    args = parser.parse_args(argv)
    logging.basicConfig(
        level="INFO", format="%(asctime)s %(levelname)s %(name)s %(message)s", stream=sys.stdout
    )
    server = ThreadingHTTPServer((args.host, args.port), handler_for(AlertLog(args.out)))
    log.info("listening on %s:%d, writing %s", args.host, args.port, args.out)
    with contextlib.suppress(KeyboardInterrupt):
        server.serve_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
