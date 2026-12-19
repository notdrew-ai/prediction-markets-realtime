"""Feeding raw-topic messages to a ``Processor``: the one path the service and every check share.

``feed`` turns one Kafka message into ``Processor.record``'s arguments, including the
record's position (session and number), which trades take their id from. ``replay``
reads a topic from the start to the end offsets seen when it began, in receive order
across partitions, so a check run after the services stop derives what they derived.
"""

from __future__ import annotations

import os
import time
from typing import Any

from pmrt.capture.frames import parse_headers
from pmrt.kafka import client_config
from pmrt.normalize.merge import TimeOrderedMerge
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


def pace(consumer: Any, topic: str, merge: TimeOrderedMerge) -> None:
    """Pause partitions far ahead in time of the others, and resume them once drained."""
    from confluent_kafka import TopicPartition

    if paused := merge.to_pause():
        consumer.pause([TopicPartition(topic, p) for p in paused])
    if resumed := merge.to_resume():
        consumer.resume([TopicPartition(topic, p) for p in resumed])


def replay(brokers: str, topic: str, processor: Processor, timeout_s: float = 1800.0) -> int:
    """Every record of ``topic`` up to the end offsets seen at the start, released across
    partitions in receive order (see ``merge``); returns the count."""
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
    merge = TimeOrderedMerge()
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
        merge.assign(ends)
        reading = set(ends)
        deadline = time.monotonic() + timeout_s
        while (reading or merge.buffered()) and time.monotonic() < deadline:
            for msg in consumer.consume(num_messages=5000, timeout=1.0):
                p = msg.partition()
                if msg.error() or p not in reading or msg.offset() >= ends[p]:
                    continue  # an error event, or newer than the end seen at the start
                merge.add(msg)
                if msg.offset() + 1 >= ends[p]:
                    merge.end(p)
                    reading.discard(p)
            for msg in merge.ready():
                feed(processor, msg)
                records += 1
            pace(consumer, topic, merge)
        if reading or merge.buffered():
            raise TimeoutError(f"partitions not read to the end in {timeout_s} s: {sorted(reading)}")
    finally:
        consumer.close()
    return records
