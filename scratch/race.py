"""librdkafka's issue 5728 as it was reported: what do the delivery reports of the lost messages say?
Then the same with each partition's first message alone."""
import sys, threading, time, uuid
from collections import Counter
import confluent_kafka
from confluent_kafka import Consumer, Producer, TopicPartition

BROKERS, PARTITIONS = "127.0.0.1:9092", 3
alone = sys.argv[1] == "alone"
print("==", sys.argv[1], confluent_kafka.version(), confluent_kafka.libversion()[0])


def send(producer, topic, reports):
    if alone:  # until the broker has it, nothing else goes to that partition
        for partition in range(PARTITIONS):
            producer.produce(topic, value=f"first-{partition}".encode(), partition=partition, on_delivery=lambda e, m: reports.append((m.value(), e, m.offset())))
        while len(reports) < PARTITIONS:
            time.sleep(0.005)
    for n in range(400):
        producer.produce(topic, value=b"%d" % n, partition=n % PARTITIONS, on_delivery=lambda e, m: reports.append((m.value(), e, m.offset())))


def there(topic):
    c = Consumer({"bootstrap.servers": BROKERS, "group.id": "scratch", "enable.auto.commit": False})
    values, waiting = Counter(), {}
    for partition in range(PARTITIONS):
        low, high = c.get_watermark_offsets(TopicPartition(topic, partition), timeout=60)
        if high > low:
            waiting[partition] = high
    c.assign([TopicPartition(topic, p, 0) for p in waiting])
    while waiting:
        for m in c.consume(500, 0.2):
            if not m.error():
                values[m.value()] += 1
                if m.offset() + 1 >= waiting.get(m.partition(), 0):
                    waiting.pop(m.partition(), None)
    c.close()
    return values


tally, t0 = Counter(), time.time()
for n in range(60):
    producer = Producer({"bootstrap.servers": BROKERS, "enable.idempotence": True, "acks": "all", "linger.ms": 0, "batch.num.messages": 3})
    stop = threading.Event()
    poller = threading.Thread(target=lambda: [producer.poll(0.01) for _ in iter(stop.is_set, True)])
    poller.start()
    topics = {f"t.{uuid.uuid4().hex[:8]}": [] for _ in range(8)}
    threads = [threading.Thread(target=send, args=(producer, *item)) for item in topics.items()]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    left = producer.flush(60)
    stop.set()
    poller.join()
    lost_now = 0
    for topic, reports in topics.items():
        values = there(topic)
        lost = {v for v, e, o in reports if e is None and not values[v]}
        nowhere = {v for v, e, o in reports if e is None and o is None}
        lost_now += len(lost)
        tally["messages"] += len(reports)
        tally["reported as failed"] += sum(e is not None for _, e, _ in reports)
        tally["reported as delivered, and not there"] += len(lost)
        tally["... of them without an offset"] += len(lost & nowhere)
        tally["reported as delivered without an offset, and there"] += len(nowhere - lost)
        tally["there twice"] += sum(c > 1 for c in values.values())
    tally["rounds"] += 1
    tally["rounds that lost messages"] += bool(lost_now)
    tally["left"] += left
print(f"done in {time.time() - t0:.0f} s")
for name, count in tally.items():
    print(f"{count:>8}  {name}")
