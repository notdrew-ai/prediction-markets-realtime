"""How many messages does the broker lose that it had answered for, when it's killed with kill -9?

Produces to the raw topic as capture does (idempotent, acks=all, five on the way, ~150 KB each), kills the
broker in the middle, starts it again and compares what it had acknowledged with what it still has."""

import json
import os
import random
import subprocess
import sys
import time

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition

ROUNDS, TOPIC = int(sys.argv[1]), "pm.raw.v1"
login = {
    "bootstrap.servers": "127.0.0.1:19092",
    "security.protocol": "SASL_PLAINTEXT",
    "sasl.mechanism": "SCRAM-SHA-256",
    "sasl.username": os.environ["KAFKA_SASL_USERNAME"],
    "sasl.password": os.environ["KAFKA_SASL_PASSWORD"],
}


def compose(*args):
    subprocess.run(["docker", "compose", *args], check=True, capture_output=True)


def end():
    consumer = Consumer({**login, "group.id": "scratch"})
    deadline = time.monotonic() + 60
    while True:
        try:
            _, high = consumer.get_watermark_offsets(TopicPartition(TOPIC, 0), timeout=5)
            consumer.close()
            return high
        except KafkaException:
            if time.monotonic() > deadline:
                raise
            time.sleep(1)


lost_in, took = [], []
for n in range(ROUNDS):
    acked, broke = {}, []
    producer = Producer(
        {
            **login,
            "acks": "all",
            "enable.idempotence": True,
            "max.in.flight.requests.per.connection": 5,
            "linger.ms": 5,
            "message.max.bytes": 4_000_000,
            "compression.type": "none",
            "log_level": 0,
        }
    )

    def delivered(error, message, sent):
        if error is None:
            acked[message.offset()] = time.monotonic()
            took.append(time.monotonic() - sent)

    def hear(seconds):
        try:
            producer.poll(seconds)
        except KafkaException as exc:  # it raises a fatal error once, and then never sends again
            broke.append(exc.args[0].name())

    kill_at, kill = time.monotonic() + 6 + random.random() * 3, None
    while kill is None or kill.poll() is None:  # it goes on until the broker is gone
        if kill is None and time.monotonic() > kill_at:
            kill = subprocess.Popen(["docker", "compose", "kill", "-s", "SIGKILL", "redpanda"], stderr=subprocess.DEVNULL)
        sent = time.monotonic()
        try:
            size = random.randrange(20_000, 150_000)
            producer.produce(TOPIC, os.urandom(size), on_delivery=lambda e, m, s=sent: delivered(e, m, s))
        except BufferError:
            pass
        while time.monotonic() < sent + 0.04:
            hear(0.002)
    hear(0.1)
    before = {offset for offset, at in acked.items()}
    compose("up", "-d", "--wait", "--no-deps", "redpanda")
    high = end()
    lost = sum(offset >= high for offset in before)
    # and does the producer go on after that, as capture's has to?
    for _ in range(20):
        try:
            sent = time.monotonic()
            producer.produce(TOPIC, os.urandom(1000), on_delivery=lambda e, m, s=sent: delivered(e, m, s))
        except KafkaException as exc:
            broke.append(exc.args[0].name())
            break
        hear(0.1)
    for _ in range(50):
        hear(0.1)
    lost_in.append(lost)
    print(f"kill {n + 1}: answered for {len(before)}, lost {lost} of them; the producer: {broke[0] if broke else 'goes on'}", flush=True)
took = sorted(took)
print(json.dumps({"kills": ROUNDS, "kills_that_lost_something": sum(n > 0 for n in lost_in), "messages_lost": sum(lost_in), "ms_to_answer": {q: round(took[int(len(took) * p)] * 1000, 1) for q, p in (("p50", 0.5), ("p90", 0.9), ("p99", 0.99))}, "answers": len(took)}))
