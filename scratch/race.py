import logging, os, sys, time
from confluent_kafka import Consumer, Producer, TopicPartition
from pmrt.capture.frames import Session, read
from pmrt.capture import sinks
from pmrt.capture.sinks import KafkaSink
from pmrt.kafka import client_config

BROKERS, TOPIC = "127.0.0.1:19092", "pm.raw.v1"
if sys.argv[1] == "fill":
    p = Producer(client_config(BROKERS, **{"acks": "all", "enable.idempotence": True, "linger.ms": 0, "batch.num.messages": 1, "queue.buffering.max.kbytes": 65536}))
    body, began = os.urandom(1 << 20), time.time()
    for n in range(300_000):
        while True:
            try:
                p.produce(TOPIC, value=body[n % 1000 * 1000 : n % 1000 * 1000 + 8000], partition=0)
                break
            except BufferError:
                p.poll(0.05)
        p.poll(0)
    print("not sent:", p.flush(300), f"filled in {time.time() - began:.0f} s", flush=True)
    raise SystemExit

logging.disable(logging.CRITICAL)
no_offset = []
if sys.argv[1] == "together":  # as before the change
    KafkaSink._room = lambda self: self.on_the_way < sinks.ON_THE_WAY
    def as_before(error, message):
        if error is None and message.offset() is None:
            no_offset.append(message)
        return None if error is None else str(error)
    sinks.not_stored = as_before
sink = KafkaSink.connect(BROKERS, TOPIC, username=os.environ["KAFKA_SASL_USERNAME"], password=os.environ["KAFKA_SASL_PASSWORD"])
session, began, first = Session("c000"), time.monotonic(), None
while True:
    sink.send(session.data(b"x" * 1000))
    sink.end_round()
    now = time.monotonic()
    if sink.delivered and first is None:
        first = now
    if sink.broken or now - began > 150 or (first and now - first > 4):
        break
    time.sleep(0.01)
left = sink.flush(60)
c = Consumer(client_config(BROKERS) | {"group.id": "scratch", "enable.auto.commit": False})
low, high = c.get_watermark_offsets(TopicPartition(TOPIC, 0), timeout=60)
at = max(low, high - 3000)
c.assign([TopicPartition(TOPIC, 0, at)])
numbers = []
while at < high:
    for m in c.consume(500, 10):
        if m.error():
            continue
        at = m.offset() + 1
        try:
            numbers += [seq for *_, s, seq in read(m) if s == session.id]
        except ValueError:
            pass
missing = sorted(set(range(1, session.last_seq + 1)) - set(numbers))
print(f"{sys.argv[1]}: {session.last_seq} records, first answer after {(first or now) - began:.1f} s; said to be delivered {sink.delivered}, without an offset {len(no_offset)} messages, "
      f"failed {sink.failed}, left {left}, broken {sink.broken}; there {len(numbers)}, MISSING {len(missing)}{' ' + str(missing[:3]) + '..' + str(missing[-1]) if missing else ''}, in order {numbers == sorted(numbers)}", flush=True)
