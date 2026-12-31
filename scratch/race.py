"""Senders like capture's, each to a topic that its first message creates (librdkafka's issue 5728)"""
import logging, sys, threading, time, uuid
from collections import Counter
import confluent_kafka
from confluent_kafka import Consumer, TopicPartition
from pmrt.capture.frames import Session, read
from pmrt.capture import sinks
from pmrt.capture.sinks import KafkaSink

BROKERS = "127.0.0.1:9092"
together = sys.argv[1] == "together"
logging.disable(logging.CRITICAL)
if together:  # as before the change
    KafkaSink._room = lambda self: self.on_the_way < sinks.ON_THE_WAY


class Sender(threading.Thread):
    def __init__(self):
        super().__init__()
        self.topic, self.session = f"t.{uuid.uuid4().hex[:8]}", Session("c000")
        self.nowhere, self.numbers_nowhere = 0, []

    def run(self):
        self.sink = sink = KafkaSink.connect(BROKERS, self.topic)
        delivered = sink._delivered

        def look(first, records, error, message):
            if error is None and message.offset() is None:
                self.numbers_nowhere += range(first.seq, first.seq + records)
                if together:  # what it did with them before the change: nothing
                    sink.on_the_way -= 1
                    sink.delivered += records
                    return
            delivered(first, records, error, message)

        sink._delivered = look
        began, first = time.monotonic(), None
        while True:
            sink.send(self.session.data(b"x" * 1000))
            sink.end_round()
            now = time.monotonic()
            if sink.delivered and first is None:
                first = now
            if sink.broken or now - began > 25 or (first and now - first > 1.5):
                break
            time.sleep(0.01)
        self.left = sink.flush(10)

    def there(self):
        c = Consumer({"bootstrap.servers": BROKERS, "group.id": "scratch", "enable.auto.commit": False})
        at, high = c.get_watermark_offsets(TopicPartition(self.topic, 0), timeout=60)
        c.assign([TopicPartition(self.topic, 0, at)])
        numbers = []
        while at < high:
            for m in c.consume(500, 0.3):
                if not m.error():
                    at = m.offset() + 1
                    numbers += [seq for *_, seq in read(m)]
        c.close()
        return numbers


print("==", sys.argv[1], confluent_kafka.version(), confluent_kafka.libversion()[0])
tally, t0 = Counter(), time.time()
for n in range(30):
    print(f'round {n}, {time.time() - t0:.0f} s', dict(tally) if n % 5 == 0 else '', flush=True)
    senders = [Sender() for _ in range(8)]
    for s in senders:
        s.start()
    for s in senders:
        s.join()
        numbers = s.there()
        missing = sorted(set(range(1, s.session.last_seq + 1)) - set(numbers))
        tally["starts"] += 1
        tally["starts with something left to send"] += bool(s.left)
        tally["records"] += s.session.last_seq
        tally["starts that lost records and went on as if nothing had happened"] += bool(missing) and not s.sink.broken
        tally["records lost that way"] += len(missing) if not s.sink.broken else 0
        tally["starts that stopped, " + str(s.sink.broken)] += bool(s.sink.broken)
        tally["records reported as delivered without an offset"] += len(s.numbers_nowhere)
        tally["... that were there all the same"] += len(set(s.numbers_nowhere) & set(numbers))
        tally["... and lost ones that weren't reported like that"] += len(set(missing) - set(s.numbers_nowhere)) if not s.sink.broken else 0
        tally["out of order or twice"] += numbers != sorted(set(numbers))
print(f'done in {time.time() - t0:.0f} s')
for name, count in tally.items():
    print(f"{count:>8}  {name}")
