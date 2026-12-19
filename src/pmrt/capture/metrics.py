"""Prometheus metrics for capture, served on ``/metrics``.

Rates and lag come from these: frames and bytes in, records sent and delivered, the
overflow size, reconnects by reason, and how long each connection has been silent.
"""

from __future__ import annotations

import time
from typing import Any

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, start_http_server

from pmrt.capture.frames import Record

NAMESPACE = "pmrt_capture"


class Metrics:
    def __init__(self, registry: CollectorRegistry | None = None) -> None:
        self.registry = registry or CollectorRegistry()
        self._per_conn: dict[str, list[Any]] = {}  # conn -> [frames child, last_frame child, last set]
        r = self.registry
        self.frames = Counter(
            "frames", "Frames received from Polymarket", ["conn"], namespace=NAMESPACE, registry=r
        )
        self.bytes = Counter("bytes", "Bytes of frames received", namespace=NAMESPACE, registry=r)
        self.opened_total = Counter("sessions", "WebSocket sessions opened", namespace=NAMESPACE, registry=r)
        self.closed_total = Counter(
            "closes", "WebSocket sessions closed, by reason", ["reason"], namespace=NAMESPACE, registry=r
        )
        self.open = Gauge("connections_open", "Connections open now", namespace=NAMESPACE, registry=r)
        self.tokens = Gauge("tokens", "Tokens subscribed", namespace=NAMESPACE, registry=r)
        self.connections = Gauge("connections", "Connections planned", namespace=NAMESPACE, registry=r)
        self.last_frame = Gauge(
            "last_frame_timestamp_seconds",
            "When each connection last got a frame",
            ["conn"],
            namespace=NAMESPACE,
            registry=r,
        )
        self.sink = Gauge(
            "sink",
            "Sink counters (sent, delivered, failed, dropped, overflow)",
            ["stat"],
            namespace=NAMESPACE,
            registry=r,
        )
        self.delivery = Histogram(
            "delivery_seconds",
            "Receive to broker acknowledgement",
            namespace=NAMESPACE,
            registry=r,
            buckets=(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30),
        )
        self.universe_refresh = Gauge(
            "universe_refresh_timestamp_seconds", "Last universe refresh", namespace=NAMESPACE, registry=r
        )

    def serve(self, port: int, addr: str = "0.0.0.0") -> None:  # noqa: S104 (inside the container network)
        start_http_server(port, addr=addr, registry=self.registry)

    # Events, called by connections
    def frame(self, conn: str, size: int) -> None:
        """Called for every frame (~18k a second when busy), so the per-connection metrics
        are looked up once, and the last-frame time is set at most once a second."""
        children = self._per_conn.get(conn)
        if children is None:
            children = self._per_conn[conn] = [self.frames.labels(conn), self.last_frame.labels(conn), 0.0]
        children[0].inc()
        self.bytes.inc(size)
        now = time.monotonic()
        if now - children[2] >= 1.0:
            children[1].set(time.time())
            children[2] = now

    def opened(self, conn: str) -> None:
        self.opened_total.inc()
        self.open.inc()

    def closed(self, conn: str, reason: str) -> None:
        self.closed_total.labels(reason[:40]).inc()
        self.open.dec()

    # Called by the sink for every acknowledged record
    def delivered(self, record: Record, ok: bool) -> None:
        if ok:  # time from receiving the frame to the broker's acknowledgement
            self.delivery.observe(max(0.0, time.time() - record.recv_ns / 1e9))

    def sink_stats(self, stats: dict[str, int]) -> None:
        for name, value in stats.items():
            self.sink.labels(name).set(value)
