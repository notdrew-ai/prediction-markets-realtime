"""Run the normalizer: rebuild books from the raw topic and publish the derived topics.

Run: ``uv run python -m pmrt.normalize`` with ``KAFKA_BROKERS`` set (and Kafka's SASL
login in the environment). ``--until-idle-s`` stops once no raw record has arrived for
that long (tests), and ``--summary-out`` writes the processor's checks at exit.
"""

from __future__ import annotations

import argparse
import cProfile
import json
import logging
import os
import pstats
import signal
import sys
import time
from collections.abc import Sequence
from pathlib import Path

from prometheus_client import CollectorRegistry, Gauge, start_http_server

from pmrt.capture.frames import RAW_TOPIC
from pmrt.kafka import client_config
from pmrt.normalize.service import Normalizer

log = logging.getLogger("pmrt.normalize")


def main(argv: Sequence[str] | None = None) -> int:
    from confluent_kafka import Consumer, Producer

    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--brokers", default=os.environ.get("KAFKA_BROKERS", "127.0.0.1:19092"))
    parser.add_argument("--topic", default=RAW_TOPIC)
    parser.add_argument("--group", default=os.environ.get("NORMALIZER_GROUP", "pmrt-normalizer"))
    parser.add_argument("--metrics-port", type=int, default=int(os.environ.get("METRICS_PORT", "9109")))
    parser.add_argument("--until-idle-s", type=float, default=None)
    parser.add_argument("--summary-out", type=Path, default=None)
    parser.add_argument(
        "--checkpoint-path",
        type=Path,
        default=Path(os.environ["CHECKPOINT_PATH"]) if os.environ.get("CHECKPOINT_PATH") else None,
        help="where to keep the checkpoint (none: always rebuild from the start of the buffer)",
    )
    parser.add_argument(
        "--checkpoint-every-s", type=float, default=float(os.environ.get("CHECKPOINT_EVERY_S", "300"))
    )
    parser.add_argument(
        "--profile-out", type=Path, default=None, help="write the 30 costliest functions (cProfile) here"
    )
    parser.add_argument("--log-level", default=os.environ.get("LOG_LEVEL", "INFO"))
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=args.log_level.upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        stream=sys.stdout,
    )

    registry = CollectorRegistry()
    records = Gauge("pmrt_normalizer_records", "Raw records processed", registry=registry)
    published = Gauge("pmrt_normalizer_published", "Derived rows published", registry=registry)
    books = Gauge("pmrt_normalizer_books", "Books in memory", registry=registry)
    missing = Gauge("pmrt_normalizer_seq_missing", "Updates missed at the source (seq)", registry=registry)
    match = Gauge(
        "pmrt_normalizer_best_price_match_rate",
        "Messages whose rebuilt best prices match Polymarket's",
        registry=registry,
    )
    dead = Gauge(
        "pmrt_normalizer_dead_letters", "Raw frames sent to the dead-letter topic", registry=registry
    )
    if args.metrics_port:
        start_http_server(args.metrics_port, registry=registry)

    stopping = False

    def stop(*_: object) -> None:
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    consumer = Consumer(
        client_config(
            args.brokers,
            **{
                "group.id": args.group,
                "enable.auto.commit": False,
                "fetch.wait.max.ms": 100,
                "max.partition.fetch.bytes": 16 << 20,  # one partition: bigger fetches to catch up
            },
        )
    )
    producer = Producer(
        client_config(
            args.brokers,
            **{
                "client.id": "pmrt-normalizer",
                "acks": "all",
                "enable.idempotence": True,
                "compression.type": "zstd",
                "linger.ms": 50,
                "message.max.bytes": 4 << 20,
                "queue.buffering.max.messages": 1_000_000,
            },
        )
    )

    def progress(n: Normalizer) -> None:
        summary = n.processor
        records.set(n.records)
        published.set(n.published)
        books.set(len(summary.books))
        missing.set(summary.missing)
        dead.set(n.dead_letters)
        total = sum(v for k, v in summary.check.items() if k.startswith("message.synced"))
        if total:
            match.set(summary.check["message.synced.match"] / total)

    normalizer = Normalizer(
        consumer,
        producer,
        raw_topic=args.topic,
        on_progress=progress,
        checkpoint_path=args.checkpoint_path,
        checkpoint_every_s=args.checkpoint_every_s,
    )

    def should_stop() -> bool:  # the idle timer starts with the first raw record
        last = normalizer.last_record_at
        idle = (
            args.until_idle_s is not None and last is not None and time.monotonic() - last > args.until_idle_s
        )
        return stopping or idle

    profiler = cProfile.Profile() if args.profile_out else None
    try:
        if profiler:
            profiler.enable()
        normalizer.run(should_stop)
    finally:
        if profiler:
            profiler.disable()
            args.profile_out.parent.mkdir(parents=True, exist_ok=True)
            with args.profile_out.open("w") as out:
                pstats.Stats(profiler, stream=out).sort_stats("tottime").print_stats(30)
        consumer.close()
    summary = {
        "records": normalizer.records,
        "published": normalizer.published,
        "dead_letters": normalizer.dead_letters,
        "resumed_from_offset": normalizer.resumed_from,
        "checkpoint_saves": normalizer.saves[-5:],
        "receive_to_processed_ms_at_most": normalizer.lag_ms.summary(),
        "derived_json_bytes": dict(sorted(normalizer.json_bytes.items())),
        **normalizer.processor.summary(),
    }
    log.info("stopped after %d records, %d rows published", normalizer.records, normalizer.published)
    if args.summary_out:
        args.summary_out.parent.mkdir(parents=True, exist_ok=True)
        args.summary_out.write_text(json.dumps(summary, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
