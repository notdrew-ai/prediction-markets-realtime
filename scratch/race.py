import logging, os, subprocess, sys, threading, time, uuid
from collections import Counter
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from pmrt.capture.frames import Session, read
from pmrt.capture import sinks
from pmrt.capture.sinks import KafkaSink
from pmrt.kafka import client_config

BROKERS = "127.0.0.1:19092"
together, what = sys.argv[1] == "together", sys.argv[2]
logging.disable(logging.CRITICAL)
if together:  # as before the change
    KafkaSink._room = lambda self: self.on_the_way < sinks.ON_THE_WAY


class Sender(threading.Thread):
    """A new capture: a record every 10 ms, until 1.5 s after the broker's first answer"""

    def __init__(self, topic):
        super().__init__()
        self.topic, self.session, self.no_offset = topic, Session("c000"), 0

    def run(self):
        self.sink = sink = KafkaSink.connect(BROKERS, self.topic, username=os.environ["KAFKA_SASL_USERNAME"], password=os.environ["KAFKA_SASL_PASSWORD"])
        delivered = sink._delivered
        if together:
            def as_before(first, records, error, message):
                if error is None and message.offset() is None:
                    self.no_offset += records
                    sink.on_the_way -= 1
                    sink.delivered += records
                    return
                delivered(first, records, error, message)
            sink._delivered = as_before
        began, first = time.monotonic(), None
        while True:
            sink.send(self.session.data(b"x" * 1000))
            sink.end_round()
            now = time.monotonic()
            if sink.delivered and first is None:
                first = now
            if sink.broken or now - began > 120 or (first and now - first > 1.5):
                break
            time.sleep(0.01)
        self.first, self.left = first, sink.flush(60)

    def there(self):
        c = Consumer(client_config(BROKERS) | {"group.id": "scratch", "enable.auto.commit": False})
        low, high = c.get_watermark_offsets(TopicPartition(self.topic, 0), timeout=60)
        at = max(low, high - 3000)
        c.assign([TopicPartition(self.topic, 0, at)])
        numbers = []
        while at < high:
            for m in c.consume(500, 10):
                if not m.error():
                    at = m.offset() + 1
                    if m.headers():  # not what the log was filled with
                        numbers += [seq for *_, s, seq in read(m) if s == self.session.id]
        c.close()
        return numbers


def judge(senders, tally):
    for s in senders:
        s.join()
        numbers = s.there()
        missing = sorted(set(range(1, s.session.last_seq + 1)) - set(numbers))
        tally["starts"] += 1
        tally["records"] += s.session.last_seq
        tally["starts that lost records without a word"] += bool(missing) and not s.sink.broken
        tally["records lost without a word"] += len(missing) if not s.sink.broken else 0
        tally["starts that stopped: " + str(s.sink.broken)[:60]] += bool(s.sink.broken)
        tally["records said to be delivered without an offset"] += s.no_offset
        tally["out of order"] += numbers != sorted(numbers)
        if missing and tally["shown"] < 6:
            tally["shown"] += 1
            print(f"  lost {missing[0]}..{missing[-1]} ({len(missing)}) of {s.session.last_seq}, without an offset {s.no_offset}, broken {s.sink.broken}", flush=True)


names = [f"old.{i}" for i in range(4)]
if what == "fill":
    from confluent_kafka import Producer
    admin = AdminClient(client_config(BROKERS))
    for f in admin.create_topics([NewTopic(name, num_partitions=1, replication_factor=1) for name in names]).values():
        f.result(timeout=60)
    p = Producer(client_config(BROKERS, **{"acks": "1", "linger.ms": 0, "batch.num.messages": 1, "queue.buffering.max.messages": 200000}))
    began = time.time()
    body = os.urandom(1000)
    for n in range(4_000_000):
        while True:
            try:
                p.produce(names[n % 4], value=body, partition=0)
                break
            except BufferError:
                p.poll(0.05)
        p.poll(0)
    print("not sent:", p.flush(300), f"4,000,000 batches in {time.time() - began:.0f} s", flush=True)
    raise SystemExit

tally, answered = Counter(), []
run = lambda *c: subprocess.run(c, check=True, capture_output=True)
for n in range(5):
    run("docker", "kill", "-s", "KILL", "pmrt-redpanda-1")
    senders = [Sender(name) for name in names]
    for s in senders:
        s.start()
    time.sleep(0.5)
    began = time.monotonic()
    run("docker", "start", "pmrt-redpanda-1")
    judge(senders, tally)
    answered += [round(s.first - began, 1) for s in senders if s.first]
print("seconds from its start to its first answer:", sorted(answered))
for name, n in tally.items():
    print(f"{n:>8}  {name}")
