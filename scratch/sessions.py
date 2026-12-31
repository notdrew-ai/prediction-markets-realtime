"""Which sessions in the raw topic don't begin with their first record, or miss one."""
import os, sys
from datetime import UTC, datetime
from confluent_kafka import Consumer, TopicPartition
from pmrt.capture.frames import CONTROL, read
from pmrt.kafka import client_config

topic = sys.argv[1]
consumer = Consumer(client_config("127.0.0.1:19092") | {"group.id": "scratch", "enable.auto.commit": False})
low, high = consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=30)
consumer.assign([TopicPartition(topic, 0, low)])
sessions, order, at = {}, [], low
while at < high:
    for m in consumer.consume(500, 5):
        if m.error():
            continue
        at = m.offset() + 1
        for conn, kind, payload, recv, session, seq in read(m):
            s = sessions.get(session)
            if s is None:
                s = sessions[session] = {"conn": conn, "first": seq, "last": 0, "missing": 0, "at": recv, "offset": m.offset(), "events": []}
                order.append(session)
            elif seq != s["last"] + 1:
                s["missing"] += seq - s["last"] - 1
            s["last"] = seq
            if kind == CONTROL and len(s["events"]) < 4:
                s["events"].append(payload[:40].decode(errors="replace"))
print(f"{topic}: {high - low} messages, {len(sessions)} sessions")
bad = [sessions[k] for k in order if sessions[k]["first"] != 1 or sessions[k]["missing"]]
print("sessions that don't begin with 1, or miss some:", len(bad))
for s in bad[:40]:
    print(f"  {datetime.fromtimestamp(s['at'] / 1e9, UTC):%H:%M:%S} {s['conn']} first {s['first']} last {s['last']} missing {s['missing']} offset {s['offset']} {s['events'][:2]}")
