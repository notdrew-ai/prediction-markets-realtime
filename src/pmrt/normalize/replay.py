"""Feeding raw-topic messages to a ``Processor``: the one path the service and every check share.

``feed`` hands ``Processor.record`` each record of one Kafka message (a round of what
capture read together, ADR 0025), with its position (session and number), which trades
take their id from. ``replay``
reads the raw topic from the start to the end offset seen when it began, so a check run
after the services stop derives exactly what they derived.

The raw topic has one partition, so its order is the order capture received frames in,
across connections. ``single_partition`` refuses anything else: when capture restarts,
tokens move to other connections, and a reader of several partitions could apply a
token's newer updates before its older ones (the chaos test found that).
"""

from __future__ import annotations

import os
import time
from typing import Any

from pmrt.capture.frames import read
from pmrt.kafka import client_config
from pmrt.normalize.processor import Processor


def feed(processor: Processor, msg: Any) -> tuple[int, int]:
    """Process one message; returns how many records it held, and when capture received the
    last of them (nanoseconds; 0 if there were none)."""
    try:
        records = read(msg)
    except ValueError as exc:
        processor.unreadable(msg.value() or b"", str(exc))
        return 0, 0
    process, received = processor.record, 0
    for conn, kind, payload, received, session, seq in records:
        process(conn, kind, payload, received, (session, seq))
    return len(records), received


def single_partition(consumer: Any, topic: str) -> int:
    """The raw topic's one partition, or an error that says why there must be one."""
    partitions = sorted(consumer.list_topics(topic, timeout=30).topics[topic].partitions)
    if len(partitions) != 1:
        raise SystemExit(
            f"{topic} has {len(partitions)} partitions; it needs exactly 1, so that records are "
            "read in the order capture received them (recreate it with one partition)"
        )
    return partitions[0]


def replay(brokers: str, topic: str, processor: Processor, timeout_s: float = 1800.0) -> int:
    """Every record of ``topic``, in order, up to the end offset seen at the start; returns
    the count."""
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(
        client_config(
            brokers,
            **{
                "group.id": f"pmrt-replay-{os.getpid()}-{int(time.time())}",
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
                "max.partition.fetch.bytes": 16 << 20,  # one partition: bigger fetches
            },
        )
    )
    records = 0
    try:
        partition = single_partition(consumer, topic)
        low, end = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=30)
        if end <= low:
            return 0
        consumer.assign([TopicPartition(topic, partition, low)])
        deadline = time.monotonic() + timeout_s
        done = False
        while not done and time.monotonic() < deadline:
            for msg in consumer.consume(num_messages=500, timeout=1.0):
                if msg.error() or msg.offset() >= end:
                    continue  # an error event, or newer than the end seen at the start
                records += feed(processor, msg)[0]
                done = msg.offset() + 1 >= end
        if not done:
            raise TimeoutError(f"{topic} not read to offset {end} in {timeout_s} s")
    finally:
        consumer.close()
    return records
