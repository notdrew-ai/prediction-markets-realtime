"""Capture into a real Redpanda broker (started by `docker compose` in CI).

Skipped unless KAFKA_BROKERS is set. Each test writes into its own fresh topic so
reruns don't see each other's records.
"""

from __future__ import annotations

import asyncio
import os
import uuid

import pytest

from pmrt import measure
from pmrt.capture.frames import Session
from pmrt.capture.service import CaptureService
from pmrt.capture.sinks import KafkaSink
from pmrt.verify_raw import consume

from ..capture.fakes import FakeMarketChannel

BROKERS = os.environ.get("KAFKA_BROKERS")
pytestmark = pytest.mark.skipif(not BROKERS, reason="needs a broker: set KAFKA_BROKERS")


def admin():
    from confluent_kafka.admin import AdminClient

    config = {"bootstrap.servers": BROKERS}
    if os.environ.get("KAFKA_SASL_USERNAME"):
        config |= {
            "security.protocol": "SASL_PLAINTEXT",
            "sasl.mechanism": "SCRAM-SHA-256",
            "sasl.username": os.environ["KAFKA_SASL_USERNAME"],
            "sasl.password": os.environ["KAFKA_SASL_PASSWORD"],
        }
    return AdminClient(config)


@pytest.fixture
def topic():
    from confluent_kafka.admin import NewTopic

    name = f"test.raw.{uuid.uuid4().hex[:8]}"
    client = admin()  # keep a reference: the futures fail if the client is collected
    futures = client.create_topics(
        [NewTopic(name, num_partitions=1, replication_factor=1, config={"max.message.bytes": "4194304"})]
    )
    futures[name].result(timeout=30)
    yield name
    client.delete_topics([name])[name].result(timeout=30)


def sink_for(topic: str) -> KafkaSink:
    return KafkaSink.connect(
        BROKERS,
        topic,
        username=os.environ.get("KAFKA_SASL_USERNAME"),
        password=os.environ.get("KAFKA_SASL_PASSWORD"),
    )


def test_every_record_arrives_once_and_in_order(topic):
    sink = sink_for(topic)
    sessions = [Session(f"c{i:03d}") for i in range(5)]
    for n in range(2000):
        for session in sessions:
            sink.send(session.data(b'{"event_type":"price_change","n":%d}' % n))
        if n % 200 == 0:
            sink.poll()
    big = sessions[0].data(b"x" * 900_000)  # the size of a full resubscribe snapshot frame
    sink.send(big)
    assert sink.flush(60) == 0
    assert sink.stats()["delivered"] == 10_001

    check = consume(BROKERS, topic, timeout_s=120)
    result = check.summary({"sessions": [{"session": s.id, "last_seq": s.last_seq} for s in sessions]})
    assert result["records"] == 10_001
    assert result["missing_inside_sessions"] == 0
    assert result["repeated"] == 0
    assert result["against_capture"]["records_lost_between_capture_and_broker"] == 0


def test_capture_service_end_to_end_against_a_fake_market_channel(topic):
    tokens = [f"t{i}" for i in range(20)]
    universe = measure.Universe(
        tokens=tokens,
        token_category={},
        token_market={t: f"m{i // 2}" for i, t in enumerate(tokens)},
        market_slug={},
    )

    async def scenario():
        sink = sink_for(topic)
        async with FakeMarketChannel(updates=50, close_first=True) as server:
            service = CaptureService(
                sink,
                lambda: universe,
                max_tokens=8,
                refresh_s=60,
                stagger_s=0.0,
                url=server.url,
                connection_kwargs={"backoff_s": (0.05, 0.1), "heartbeat_s": 0.2},
            )
            stop = asyncio.Event()
            task = asyncio.create_task(service.run(stop))
            await asyncio.sleep(3)
            stop.set()
            await asyncio.wait_for(task, 30)
        assert await asyncio.to_thread(sink.flush, 60) == 0
        return service

    service = asyncio.run(scenario())
    captured = [s for c in service.connections for s in c.finished_sessions]
    assert len(service.connections) == 3  # 20 tokens, 8 per connection, markets kept whole
    assert len(captured) >= 4  # the first session was closed by the server and reopened

    result = consume(BROKERS, topic, timeout_s=120).summary({"sessions": captured})
    assert result["missing_inside_sessions"] == 0
    assert result["repeated"] == 0
    assert result["against_capture"]["sessions_absent_from_broker"] == 0
    assert result["against_capture"]["records_lost_between_capture_and_broker"] == 0


def test_the_sink_goes_back_15_minutes_after_the_server_restarts(topic, tmp_path):
    """What was written 15 minutes before the last committed message is found again by its time, and the
    offsets are moved back to it, once for each boot."""
    import time

    from confluent_kafka import Consumer, Producer

    from pmrt.kafka import client_config
    from pmrt.sink.rewind import starts

    now_ms = int(time.time() * 1000)
    producer = Producer(client_config(BROKERS, **{"acks": "all", "enable.idempotence": True}))
    for minute in range(120):  # two hours, up to two hours ago
        producer.produce(topic, value=b"row", partition=0, timestamp=now_ms - (240 - minute) * 60_000)
    assert producer.flush(30) == 0

    config = {"group.id": f"test-{topic}", "enable.auto.commit": False, "auto.offset.reset": "earliest"}

    def start(boot, last=None):
        """Where it starts. Then it reads up to the message ``last``, if there is one, and commits it."""
        found = []
        consumer = Consumer(client_config(BROKERS, **config))
        reader = Consumer(client_config(BROKERS, **config | {"group.id": f"test-reader-{topic}"}))

        def on_assign(consumer, partitions):
            began = starts(consumer, reader, partitions, tmp_path / "last-boot", boot)
            found.extend(at.offset for at in began)
            consumer.assign(began)

        consumer.subscribe([topic], on_assign=on_assign)
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline and (last is not None or not found):
            msg = consumer.poll(1.0)
            if msg is not None and msg.offset() == last:
                consumer.commit(msg, asynchronous=False)
                break
        consumer.close()
        reader.close()
        return found

    [at] = start("one", last=99)
    assert at < 0  # nothing committed yet: from the beginning
    assert start("one") == [100]
    assert start("two") == [84]  # the last one read was from minute 99, so from minute 84 on
    assert start("two", last=104) == [84]  # it had stored nothing yet: from there again, not further back
    assert start("two") == [105]
