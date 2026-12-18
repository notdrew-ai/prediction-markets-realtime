"""Rebuild every book from the raw topic and report how well it holds up.

Reads ``pm.raw.v1`` from the start to the end offsets seen when it began, in order
within each partition (each connection's records are on one partition), and runs
them through ``Processor``. The output is aggregates only: event counts, ``seq``
results, and how often the rebuilt best bid and ask equal the ones Polymarket sends.

Run: ``uv run python -m pmrt.normalize.check --brokers 127.0.0.1:19092 --out out/books.json``
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import orjson

from pmrt.capture.frames import RAW_TOPIC, parse_headers
from pmrt.normalize.processor import Processor


def run(brokers: str, topic: str, timeout_s: float) -> dict[str, Any]:
    from confluent_kafka import Consumer, TopicPartition

    config: dict[str, Any] = {
        "bootstrap.servers": brokers,
        "group.id": f"pmrt-books-check-{os.getpid()}-{int(time.time())}",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    }
    if os.environ.get("KAFKA_SASL_USERNAME"):
        config |= {
            "security.protocol": "SASL_PLAINTEXT",
            "sasl.mechanism": os.environ.get("KAFKA_SASL_MECHANISM", "SCRAM-SHA-256"),
            "sasl.username": os.environ["KAFKA_SASL_USERNAME"],
            "sasl.password": os.environ.get("KAFKA_SASL_PASSWORD", ""),
        }
    consumer = Consumer(config)
    derived_bytes: dict[str, int] = {}

    def measure_row(kind: str, row: dict[str, Any]) -> None:  # sizes the derived data, as JSON
        derived_bytes[kind] = derived_bytes.get(kind, 0) + len(orjson.dumps(row))

    processor = Processor(measure_row)
    started = time.monotonic()
    records = 0
    try:
        metadata = consumer.list_topics(topic, timeout=30)
        ends: dict[int, int] = {}
        assignment = []
        for p in sorted(metadata.topics[topic].partitions):
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=30)
            if high > low:
                ends[p] = high
                assignment.append(TopicPartition(topic, p, low))
        consumer.assign(assignment)
        deadline = time.monotonic() + timeout_s
        while ends and time.monotonic() < deadline:
            batch = consumer.consume(num_messages=5000, timeout=1.0)
            for msg in batch:
                if msg.error():
                    continue
                headers = parse_headers(msg.headers())
                processor.record(
                    (msg.key() or b"").decode(),
                    headers.get("kind", ""),
                    msg.value() or b"",
                    int(headers.get("recv_ns", "0") or 0),
                )
                records += 1
                if msg.offset() + 1 >= ends.get(msg.partition(), 0):
                    ends.pop(msg.partition(), None)
        if ends:
            raise TimeoutError(f"partitions not read to the end in {timeout_s} s: {sorted(ends)}")
    finally:
        consumer.close()
    processor.finish()
    elapsed = time.monotonic() - started
    summary = processor.summary()
    span_s = (
        (processor.last_ms - processor.first_ms) / 1000 if processor.first_ms and processor.last_ms else 0
    )
    return {
        "records": records,
        "seconds": round(elapsed, 1),
        "records_per_second": round(records / elapsed) if elapsed else None,
        **summary,
        "derived_json_bytes": derived_bytes,
        "derived_json_mb_per_day": {
            kind: round(size / span_s * 86_400 / 1e6, 1) for kind, size in derived_bytes.items()
        }
        if span_s
        else {},
        "event_time_span_seconds": round(span_s, 1),
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--brokers", default=os.environ.get("KAFKA_BROKERS", "127.0.0.1:19092"))
    parser.add_argument("--topic", default=RAW_TOPIC)
    parser.add_argument("--timeout-s", type=float, default=1800.0)
    parser.add_argument("--out", type=Path, default=None)
    args = parser.parse_args(argv)
    result = run(args.brokers, args.topic, args.timeout_s)
    text = json.dumps(result, indent=2)
    print(text)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
