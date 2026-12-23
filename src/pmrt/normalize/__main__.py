"""Run the normalizer: rebuild books from the raw topic and publish the derived topics.

Run: ``uv run python -m pmrt.normalize`` with ``KAFKA_BROKERS`` set (and Kafka's SASL
login in the environment). ``--until-idle-s`` stops once no raw record has arrived for
that long (tests), and ``--summary-out`` writes the processor's checks at exit.

``--lanes N --lane I`` (or ``LANES`` and ``LANE``) reads lane I's raw topic in its own
consumer group (see ``pmrt.lanes``). Each lane's normalizer needs its own checkpoint file.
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

from prometheus_client import CollectorRegistry

from pmrt import lanes
from pmrt.kafka import client_config, ensure_topics
from pmrt.metrics import serve
from pmrt.normalize.derived import TOPICS
from pmrt.normalize.metrics import NormalizerCollector
from pmrt.normalize.service import Normalizer

log = logging.getLogger("pmrt.normalize")


def main(argv: Sequence[str] | None = None) -> int:
    from confluent_kafka import Consumer, Producer

    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--brokers", default=os.environ.get("KAFKA_BROKERS", "127.0.0.1:19092"))
    parser.add_argument("--lanes", type=int, default=int(os.environ.get("LANES") or 1), help="how many lanes")
    parser.add_argument("--lane", type=int, default=int(os.environ.get("LANE") or 0), help="the lane to read")
    parser.add_argument("--topic", default=os.environ.get("RAW_TOPIC"), help="default: the lane's raw topic")
    parser.add_argument("--group", default=os.environ.get("NORMALIZER_GROUP"), help="default: the lane's")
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
    try:
        args.topic = args.topic or lanes.raw_topic(args.lanes, args.lane)
        args.group = args.group or lanes.normalizer_group(args.lanes, args.lane)
    except ValueError as exc:
        parser.error(str(exc))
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

    def committed(error: object, _: object) -> None:
        if error is not None:  # the next commit covers it
            log.warning("a commit of the raw offsets failed: %s", error)

    if changed := ensure_topics(args.brokers, TOPICS.values()):
        log.info("created, or changed the retention of, %s", ", ".join(changed))
    consumer = Consumer(
        client_config(
            args.brokers,
            **{
                "group.id": args.group,
                "enable.auto.commit": False,
                "on_commit": committed,
                "fetch.wait.max.ms": 100,
                "max.partition.fetch.bytes": 16 << 20,  # one partition: bigger fetches to catch up
            },
        )
    )

    def producer(**settings: object) -> Producer:
        return Producer(
            client_config(
                args.brokers,
                **{
                    "client.id": "pmrt-normalizer",
                    "acks": "all",
                    "enable.idempotence": True,
                    "compression.type": "zstd",
                    "message.max.bytes": 4 << 20,
                    "queue.buffering.max.messages": 1_000_000,
                    "queue.buffering.max.kbytes": 256 << 10,  # 256 MB; when it's full, processing waits
                },
                **settings,
            )
        )

    normalizer = Normalizer(
        consumer,
        producer(**{"linger.ms": 50}),
        rollups=producer(**{"linger.ms": 1000, "batch.size": 4 << 20}),  # fewer, larger requests
        raw_topic=args.topic,
        lane=args.lane,
        checkpoint_path=args.checkpoint_path,
        checkpoint_every_s=args.checkpoint_every_s,
    )
    registry = CollectorRegistry()
    registry.register(NormalizerCollector(normalizer))
    serve(registry, args.metrics_port)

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
        "lanes": args.lanes,
        "lane": args.lane,
        "topic": args.topic,
        "records": normalizer.records,
        "published": normalizer.published,
        "dead_letters": normalizer.dead_letters,
        "resumed_from_offset": normalizer.resumed_from,
        "checkpoint_saves": list(normalizer.saves)[-5:],
        "receive_to_processed_ms_at_most": normalizer.lag_ms.summary(),
        "receive_to_delivered_ms_at_most": normalizer.delivered_ms.summary(),
        "source_event_to_receive_ms_at_most": normalizer.processor.source_lag.summary(),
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
