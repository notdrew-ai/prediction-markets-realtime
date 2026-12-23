"""The normalizer of the given checkout reading the quick broker and writing to the slow one."""
import os, sys, time, threading, resource
sys.path.insert(0, sys.argv[1])
from collections import deque
from confluent_kafka import Consumer, Producer, TopicPartition
from pmrt.capture import frames
from pmrt.normalize.service import Normalizer
SECONDS = float(sys.argv[2])
new = not hasattr(Normalizer, "checkpoint")
limit = int(sys.argv[3]) if len(sys.argv) > 3 else 1_000_000
raw, out = open("/tmp/bench/slow/raw").read(), open("/tmp/bench/slow/out").read()
consumer = Consumer({"bootstrap.servers": raw, "group.id": "g", "enable.auto.commit": False, "fetch.wait.max.ms": 100, "max.partition.fetch.bytes": 16 << 20, "log_level": 0})
SHIFT = int(open("/tmp/bench/slow/shift").read())
handled = deque()  # offset, received, records
processed, stored = [], []  # (records, ms)
class C:
    def __init__(self, c): self.c = c
    def subscribe(self, *a, **k): pass
    def commit(self, offsets, asynchronous=True):
        now = time.time_ns()
        while handled and handled[0][0] < offsets[0].offset:
            _, received, k = handled.popleft(); stored.append((k, (now - received) / 1e6))
        return self.c.commit(offsets=offsets, asynchronous=asynchronous)
    def __getattr__(self, name): return getattr(self.c, name)
consumer.assign([TopicPartition("pm.raw.v1", 0, 0)])
live, rollup = [], []
class P:
    """A producer, timing every row's delivery."""
    def __init__(self, producer): self.producer = producer
    def produce(self, topic, on_delivery=None, **k):
        into, before = live if topic in {"pm.trades.v1", "pm.tob.v1"} else rollup, (time.time_ns() - last["ns"]) / 1e6
        def answered(error, msg):  # librdkafka's own time from produce() to the broker's answer
            into.append((1, before + (msg.latency() or 0) * 1000))
            if new or error: on_delivery(error, msg)
        self.producer.produce(topic, on_delivery=answered, **k)
    def poll(self, t=0): return self.producer.poll(t)
    def flush(self, t=60): return self.producer.flush(t)
    def __len__(self): return len(self.producer)
class N(Normalizer):
    def handle(self, msg):
        before = self.records
        super().handle(msg)
        k = self.records - before
        ms = msg.timestamp()[1]
        received = last["ns"]
        processed.append((k, (time.time_ns() - received) / 1e6)); handled.append((msg.offset(), received, k))
import pmrt.normalize.service as service
last = {"ns": 0}
real = service.feed
def feed(processor, msg):
    last["ns"] = frames.read(msg)[0][3] - SHIFT
    return real(processor, msg)
service.feed = feed
stats = {"tx": 0}
def counted(name):
    def heard(text):
        import json
        d = json.loads(text); stats[name] = sum(b["req"].get("Produce", 0) for b in d["brokers"].values())
    return heard
def make(name, **more):
    return P(Producer({"bootstrap.servers": out, "acks": "all", "enable.idempotence": True, "compression.type": "zstd", "linger.ms": 50, "message.max.bytes": 4 << 20, "queue.buffering.max.messages": 1_000_000, "log_level": 0, "statistics.interval.ms": 1000, "stats_cb": counted(name), **more}))
first = make("live", **eval(os.environ.get("LIVE", "{}")))
if new and not os.environ.get("ONE"):
    second = make("rollups", **{"linger.ms": 1000, "batch.size": 4 << 20, **eval(os.environ.get("ROLLUPS", "{}"))})
    n = N(C(consumer), first, rollups=second)
else:
    second = None; n = N(C(consumer), first)
producer = first
if not new:  # the old code hears of deliveries once a second, in flush(): listen all the time instead
    def listen():
        while True: first.producer.poll(0.01)
    threading.Thread(target=listen, daemon=True).start()
def threads():
    out = {}
    for t in os.listdir("/proc/self/task"):
        f = open(f"/proc/self/task/{t}/stat").read(); name = f[f.index("(") + 1:f.rindex(")")]; r = f[f.rindex(")") + 2:].split()
        out[(name, t)] = (int(r[11]) + int(r[12])) / os.sysconf("SC_CLK_TCK")
    return out
def q(values, p):
    values = sorted(values, key=lambda v: v[1]); total = sum(k for k, _ in values); seen = 0
    for k, ms in values:
        seen += k
        if seen >= p * total: return round(ms / 1000, 2)
def watch():
    while n.records < 7900 + 5000: time.sleep(0.2)
    processed.clear(); stored.clear(); live.clear(); rollup.clear(); r, t = n.records, time.monotonic(); deepest = 0; pub = n.published; req = dict(stats)
    c0 = time.process_time(); t0 = threads()
    while time.monotonic() - t < SECONDS:
        deepest = max(deepest, len(first) + (len(second) if second else 0)); time.sleep(0.05)
    a, b, l, m = list(processed), list(stored), list(live), list(rollup); d = time.monotonic() - t; k = n.records - r
    print(f"{'new' if new else 'old'}: {k / d:.0f} records/s, {(n.published - pub) / d:.0f} rows/s, CPU {(time.process_time() - c0) / d:.2f}; seconds behind when processed: p50 {q(a, .5)} p99 {q(a, .99)} max {round(max(x for _, x in a) / 1000, 2)}; live rows in the broker after p50 {q(l, .5)} p99 {q(l, .99)} max {round(max(x for _, x in l) / 1000, 2)} ({len(l)}); rollups p50 {q(m, .5)} p99 {q(m, .99)} max {round(max(x for _, x in m) / 1000, 2)} ({len(m)}); committed p99 {q(b, .99)}; {(sum(stats.values()) - sum(req.values())) / d:.0f} requests/s; most rows waiting {deepest}; memory {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024} MB", flush=True)
    t1 = threads(); print("  threads:", {f"{name}": round((v - t0.get((name, t), 0)) / d, 3) for (name, t), v in sorted(t1.items(), key=lambda x: -(x[1] - t0.get(x[0], 0)))[:6]}, [(name, round((v - t0.get((name, t), 0)) / d, 3)) for (name, t), v in t1.items() if v - t0.get((name, t), 0) > 0.5], flush=True)
    os._exit(0)
threading.Thread(target=watch, daemon=True).start()
n.run(lambda: False)
