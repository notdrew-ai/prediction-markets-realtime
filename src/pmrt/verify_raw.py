"""Check the raw topic for loss and duplicates inside the platform.

Capture numbers every record 1, 2, 3, ... within each WebSocket session, and the topic has
one partition, so on the broker each session's records must arrive in order with no
number missing or repeated, whichever messages they travelled in (ADR 0025). This reads
the topic from the start to the end offsets seen when it began and checks exactly that.

Given capture's ``--summary-out`` file, it also checks that every session capture
numbered reached the broker in full: the strongest claim, "nothing lost between the
socket and the broker", becomes a count anyone can rerun.

Run: ``uv run python -m pmrt.verify_raw --brokers localhost:19092 --capture-summary out/capture.json``
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from pmrt.capture.frames import CONTROL, DATA, RAW_TOPIC, Received, read
from pmrt.kafka import client_config
from pmrt.normalize.replay import single_partition


@dataclass
class SessionCheck:
    conn: str
    last: int = 0
    records: int = 0
    data: int = 0
    control: int = 0
    missing: int = 0
    repeated: int = 0
    first_seq: int | None = None
    events: list[str] = field(default_factory=list)


@dataclass
class Check:
    sessions: dict[str, SessionCheck] = field(default_factory=dict)
    messages: int = 0
    records: int = 0
    bytes: int = 0
    unreadable: int = 0
    first_recv_ns: int | None = None
    last_recv_ns: int | None = None

    def message(self, message: Any) -> None:
        self.messages += 1
        try:
            records = read(message)
        except ValueError:
            self.unreadable += 1
            return
        for record in records:
            self.add(record)

    def add(self, record: Received) -> None:
        conn, kind, payload, recv_ns, session, seq = record
        self.records += 1
        self.bytes += len(payload)
        self.first_recv_ns = recv_ns if self.first_recv_ns is None else min(self.first_recv_ns, recv_ns)
        self.last_recv_ns = recv_ns if self.last_recv_ns is None else max(self.last_recv_ns, recv_ns)
        state = self.sessions.get(session)
        if state is None:
            state = self.sessions[session] = SessionCheck(conn=conn)
            state.first_seq = seq  # not 1: retention cut the session's start, or records were lost
        elif seq <= state.last:
            state.repeated += 1
            return
        elif seq != state.last + 1:
            state.missing += seq - state.last - 1
        state.last = seq
        state.records += 1
        if kind == DATA:
            state.data += 1
        elif kind == CONTROL:
            state.control += 1
            try:
                state.events.append(json.loads(payload).get("event", "?"))
            except ValueError:
                state.events.append("?")

    def summary(self, capture: dict[str, Any] | None = None) -> dict[str, Any]:
        result: dict[str, Any] = {
            "messages": self.messages,
            "records": self.records,
            "bytes": self.bytes,
            "sessions": len(self.sessions),
            "data_records": sum(s.data for s in self.sessions.values()),
            "control_records": sum(s.control for s in self.sessions.values()),
            "missing_inside_sessions": sum(s.missing for s in self.sessions.values()),
            "repeated": sum(s.repeated for s in self.sessions.values()),
            "sessions_not_starting_at_1": sum(1 for s in self.sessions.values() if s.first_seq != 1),
            "records_before_first_seen": sum((s.first_seq or 1) - 1 for s in self.sessions.values()),
            "unreadable_messages": self.unreadable,
            "span_seconds": round((self.last_recv_ns - self.first_recv_ns) / 1e9, 1)
            if self.first_recv_ns is not None and self.last_recv_ns is not None
            else None,
        }
        if capture is not None:
            result["against_capture"] = compare(self, capture.get("sessions", []))
        return result


def compare(check: Check, captured: Iterable[dict[str, Any]]) -> dict[str, Any]:
    """Did every record capture numbered reach the broker?"""
    captured = list(captured)
    expected = absent = short = 0
    shortfall = 0
    for session in captured:
        expected += session["last_seq"]
        state = check.sessions.get(session["session"])
        if state is None:
            absent += 1
            shortfall += session["last_seq"]
        elif state.last < session["last_seq"] or state.missing or state.first_seq != 1:
            short += 1
            shortfall += session["last_seq"] - state.last + state.missing + (state.first_seq or 1) - 1
    return {
        "sessions_captured": len(captured),
        "records_numbered_by_capture": expected,
        "sessions_absent_from_broker": absent,
        "sessions_short": short,
        "records_lost_between_capture_and_broker": shortfall,
    }


def consume(brokers: str, topic: str, timeout_s: float) -> Check:
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(
        client_config(
            brokers,
            **{
                "group.id": f"pmrt-verify-{os.getpid()}-{int(time.time())}",
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
            },
        )
    )
    check = Check()
    try:
        partition = single_partition(consumer, topic)
        offset, end = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=30)
        consumer.assign([TopicPartition(topic, partition, offset)])
        deadline = time.monotonic() + timeout_s
        while offset < end and time.monotonic() < deadline:
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                continue  # nothing yet, or a transient error
            check.message(msg)
            offset = msg.offset() + 1
        if offset < end:
            raise TimeoutError(f"{topic} read to offset {offset} of {end} in {timeout_s} s")
    finally:
        consumer.close()
    return check


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--brokers", default=os.environ.get("KAFKA_BROKERS", "localhost:19092"))
    parser.add_argument("--topic", default=RAW_TOPIC)
    parser.add_argument("--capture-summary", type=Path, default=None)
    parser.add_argument("--timeout-s", type=float, default=600.0)
    parser.add_argument("--out", type=Path, default=None)
    args = parser.parse_args(argv)
    capture = json.loads(args.capture_summary.read_text()) if args.capture_summary else None
    result = consume(args.brokers, args.topic, args.timeout_s).summary(capture)
    text = json.dumps(result, indent=2)
    print(text)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text + "\n")
    lost = result["missing_inside_sessions"] + result["repeated"] + result["unreadable_messages"]
    if capture is not None:
        lost += result["against_capture"]["records_lost_between_capture_and_broker"]
    return 1 if lost else 0


if __name__ == "__main__":
    sys.exit(main())
