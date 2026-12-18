"""Feeding raw-topic messages to a ``Processor``: the one path the service and every check share.

``feed`` turns one Kafka message into ``Processor.record``'s arguments, including the
record's position (session and number), which trades take their id from. ``replay``
reads a topic from the start to the end offsets seen when it began, so a check run
after the services stop sees exactly what they saw.
"""

from __future__ import annotations

import os
import time
from typing import Any

from pmrt.capture.frames import parse_headers
from pmrt.kafka import client_config
from pmrt.normalize.processor import Processor


def feed(processor: Processor, msg: Any) -> None:
    headers = parse_headers(msg.headers())
    session, seq = headers.get("session"), headers.get("seq")
    processor.record(
        (msg.key() or b"").decode(),
        headers.get("kind", ""),
        msg.value() or b"",
        int(headers.get("recv_ns", "0") or 0),
        f"{session}:{seq}" if session and seq else None,
    )


def replay(brokers: str, topic: str, processor: Processor, timeout_s: float = 1800.0) -> int:
    """Every record of ``topic`` up to the end offsets seen at the start; returns the count.
    Each partition is read in order (a connection's records are all on one partition)."""
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(
        client_config(
            brokers,
            **{
                "group.id": f"pmrt-replay-{os.getpid()}-{int(time.time())}",
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
            },
        )
    )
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
            for msg in consumer.consume(num_messages=5000, timeout=1.0):
                if msg.error() or msg.partition() not in ends:
                    continue
                feed(processor, msg)
                records += 1
                if msg.offset() + 1 >= ends[msg.partition()]:
                    ends.pop(msg.partition())
        if ends:
            raise TimeoutError(f"partitions not read to the end in {timeout_s} s: {sorted(ends)}")
    finally:
        consumer.close()
    return records
