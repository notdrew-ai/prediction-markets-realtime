"""Prometheus metrics for capture, served on ``/metrics``.

Rates and lag come from these: frames and bytes in, records sent and delivered, the
overflow size, reconnects by reason, and how long each connection has been silent.
"""

from __future__ import annotations

import time

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram

from pmrt.capture.frames import Record
from pmrt.metrics import serve

NAMESPACE = "pmrt_capture"


class Metrics:
    def __init__(self, registry: CollectorRegistry | None = None) -> None:
        self.registry = registry or CollectorRegistry()
        r = self.registry
        self.frames_total = Counter(
            "frames", "Frames received from Polymarket", ["conn"], namespace=NAMESPACE, registry=r
        )
        self.bytes = Counter("bytes", "Bytes of frames received", namespace=NAMESPACE, registry=r)
        self.packets_total = Counter(
            "packets", "TCP packets with data received", namespace=NAMESPACE, registry=r
        )
        self.out_of_order_total = Counter(
            "packets_out_of_order",
            "Of those, the ones that came after a hole: a packet before them was lost or overtaken",
            namespace=NAMESPACE,
            registry=r,
        )
        self.unread = Gauge(
            "unread_bytes",
            "Bytes that have arrived and wait for capture to read them",
            namespace=NAMESPACE,
            registry=r,
        )
        self.reported = (0, 0)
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
        self.results_waiting = Gauge(
            "results_waiting",
            "Markets that left the listing, aren't open any more, and have no result yet",
            namespace=NAMESPACE,
            registry=r,
        )

    def serve(self, port: int, addr: str = "0.0.0.0") -> None:  # noqa: S104 (inside the container network)
        serve(self.registry, port, addr)

    # Events, called by the service (frames once a second per connection, not for each)
    def frames(self, conn: str, count: int, size: int, last_ns: int) -> None:
        self.frames_total.labels(conn).inc(count)
        self.bytes.inc(size)
        self.last_frame.labels(conn).set(last_ns / 1e9)

    def packets(self, count: int, out_of_order: int, unread: int) -> None:
        before, before_out_of_order = self.reported
        self.packets_total.inc(count - before)
        self.out_of_order_total.inc(out_of_order - before_out_of_order)
        self.unread.set(unread)
        self.reported = (count, out_of_order)

    def opened(self, conn: str) -> None:
        self.opened_total.inc()
        self.open.inc()

    def closed(self, conn: str, reason: str) -> None:
        self.closed_total.labels(reason[:40]).inc()
        self.open.dec()

    # Called by the sink for each round the broker has
    def delivered(self, record: Record) -> None:
        """Time from receiving its first frame to the broker's acknowledgement."""
        self.delivery.observe(max(0.0, time.time() - record.recv_ns / 1e9))

    def sink_stats(self, stats: dict[str, int]) -> None:
        for name, value in stats.items():
            self.sink.labels(name).set(value)
