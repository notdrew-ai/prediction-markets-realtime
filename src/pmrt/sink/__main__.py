"""Load the derived topics into ClickHouse.

Run: ``uv run python -m pmrt.sink`` with ``KAFKA_BROKERS``, ``CLICKHOUSE_URL``,
``CLICKHOUSE_USER`` and ``CLICKHOUSE_PASSWORD`` set (Kafka's SASL login also from the
environment). It applies the schema, then loads until stopped. ``--until-idle-s`` stops
once no row has arrived for that long after the first one (tests and the smoke run).
After a restart of the server it goes back 15 minutes (``pmrt.sink.rewind``).
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sys
import time
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from prometheus_client import CollectorRegistry

from pmrt.kafka import client_config, ensure_topics, not_stored
from pmrt.metrics import serve
from pmrt.normalize.derived import TOPICS
from pmrt.sink.clickhouse import DLQ_TOPIC, ClickHouseHttp, Loader, SinkStats, apply_schema, run
from pmrt.sink.metrics import SinkCollector
from pmrt.sink.rewind import boot_id, starts

log = logging.getLogger("pmrt.sink")


def main(argv: Sequence[str] | None = None) -> int:
    from confluent_kafka import Consumer, Producer

    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--brokers", default=os.environ.get("KAFKA_BROKERS", "127.0.0.1:19092"))
    parser.add_argument("--clickhouse-url", default=os.environ.get("CLICKHOUSE_URL", "http://127.0.0.1:8123"))
    parser.add_argument("--group", default=os.environ.get("SINK_GROUP", "pmrt-sink"))
    parser.add_argument("--metrics-port", type=int, default=int(os.environ.get("METRICS_PORT", "9110")))
    parser.add_argument("--until-idle-s", type=float, default=None, help="stop this long after the last row")
    parser.add_argument(
        "--max-wait-s",
        type=float,
        default=float(os.environ.get("SINK_MAX_WAIT_S", "0.5")),
        help="the longest a row waits for its batch (two inserts a second per busy table at 0.5)",
    )
    parser.add_argument(
        "--last-boot-path",
        type=Path,
        default=os.environ.get("LAST_BOOT_PATH"),
        help="keep here for which boot of the server the sink has read the last 15 minutes again "
        "(pmrt.sink.rewind); without it, it never does",
    )
    parser.add_argument(
        "--boot-id",
        default=os.environ.get("BOOT_ID"),
        help="which boot of the server this is (the chaos test's; default: the kernel's own)",
    )
    parser.add_argument("--summary-out", type=Path, default=None)
    parser.add_argument("--log-level", default=os.environ.get("LOG_LEVEL", "INFO"))
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=args.log_level.upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        stream=sys.stdout,
    )

    stopping = False

    def stop(*_: object) -> None:
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    # Metrics are served from the start, so a sink waiting for ClickHouse shows as up and failing.
    stats = SinkStats()
    registry = CollectorRegistry()
    registry.register(SinkCollector(stats))
    serve(registry, args.metrics_port)

    clickhouse = ClickHouseHttp(
        args.clickhouse_url,
        os.environ.get("CLICKHOUSE_USER", "pmrt"),
        os.environ.get("CLICKHOUSE_PASSWORD", ""),
    )
    wait_for_clickhouse(clickhouse, lambda: stopping, stats)
    log.info("schema applied (%d statements)", apply_schema(clickhouse))

    if changed := ensure_topics(args.brokers, TOPICS.values()):
        log.info("created, or changed the retention of, %s", ", ".join(changed))
    config = client_config(
        args.brokers,
        **{
            "group.id": args.group,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            # Retrying an insert blocks polling; stay in the group through a long outage
            "max.poll.interval.ms": 3_600_000,
        },
    )
    consumer = Consumer(config)

    def on_assign(consumer: Any, partitions: list[Any]) -> None:
        if args.last_boot_path is None:
            return
        reader = Consumer(config | {"group.id": f"{args.group}-looks-back"})
        try:
            boot = args.boot_id or boot_id()
            consumer.assign(starts(consumer, reader, partitions, args.last_boot_path, boot))
        finally:
            reader.close()

    consumer.subscribe(list(TOPICS.values()), on_assign=on_assign)
    dlq = Producer(client_config(args.brokers, **{"acks": "all", "enable.idempotence": True}))

    def dead_letter(table: str, row: bytes, error: str) -> None:
        answers: list[str | None] = []
        dlq.produce(
            DLQ_TOPIC,
            value=row,
            headers=[("source", b"sink"), ("table", table.encode()), ("error", error.encode()[:1000])],
            on_delivery=lambda *report: answers.append(not_stored(*report)),
        )
        if dlq.flush(30) or any(answers):
            raise RuntimeError(f"dead-letter row not delivered: {answers or 'timed out'}")

    loader = Loader(clickhouse, dead_letter, stop=lambda: stopping, stats=stats)
    last_batch: list[float | None] = [None]  # the idle timer starts with the first batch

    def on_batch(stats: SinkStats) -> None:
        last_batch[0] = time.monotonic()

    def should_stop() -> bool:
        last = last_batch[0]
        idle = (
            args.until_idle_s is not None and last is not None and time.monotonic() - last > args.until_idle_s
        )
        return stopping or idle

    try:
        run(consumer, loader, should_stop, max_wait_s=args.max_wait_s, on_batch=on_batch)
    finally:
        consumer.close()
        dlq.flush(30)
    summary = json.dumps(loader.stats.__dict__, indent=2, sort_keys=True)
    log.info("stopped: %s", summary)
    if args.summary_out:
        args.summary_out.parent.mkdir(parents=True, exist_ok=True)
        args.summary_out.write_text(summary + "\n")
    return 0


def wait_for_clickhouse(
    clickhouse: ClickHouseHttp,
    stopping: Callable[[], bool],
    stats: SinkStats | None = None,
    timeout_s: float = 300,
) -> None:
    """ClickHouse can come up after the sink (compose, a reboot): wait for it, up to ``timeout_s``.
    While it waits, ``stats`` shows inserts as failing."""
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            clickhouse.query("SELECT 1")
            if stats is not None:
                stats.failing_since = None
            return
        except Exception as exc:  # any failure here means "not ready yet"
            if stats is not None and stats.failing_since is None:
                stats.failing_since = time.time()
            if time.monotonic() > deadline or stopping():
                raise SystemExit(f"ClickHouse not reachable: {exc!r}") from exc
            log.info("waiting for ClickHouse: %r", exc)
            time.sleep(2)


if __name__ == "__main__":
    raise SystemExit(main())
