"""The normalizer service as it is in the given checkout, against the mock broker."""
import os, sys, time, threading
sys.path.insert(0, sys.argv[1])
from confluent_kafka import Consumer, Producer, TopicPartition
from pmrt.normalize.service import Normalizer
SECONDS = float(sys.argv[2])
brokers = open("/tmp/bench/broker").read()
def threads():
    out = {}
    for t in os.listdir("/proc/self/task"):
        f = open(f"/proc/self/task/{t}/stat").read(); name = f[f.index("(") + 1:f.rindex(")")]; r = f[f.rindex(")") + 2:].split()
        k = name if int(t) != os.getpid() else "main"; out[k] = out.get(k, 0) + (int(r[11]) + int(r[12])) / os.sysconf("SC_CLK_TCK")
    return out
consumer = Consumer({"bootstrap.servers": brokers, "group.id": "g", "enable.auto.commit": False, "fetch.wait.max.ms": 100, "max.partition.fetch.bytes": 16 << 20, "log_level": 0, **(eval(sys.argv[3]) if len(sys.argv) > 3 else {})})
new = not hasattr(Normalizer, "checkpoint")
def make(**more): return Producer({"bootstrap.servers": brokers, "acks": "all", "enable.idempotence": True, "compression.type": "zstd", "linger.ms": 50, "message.max.bytes": 4 << 20, "queue.buffering.max.messages": 1_000_000, "log_level": 0, **more})
class C:
    def __init__(self, c): self.c = c
    def subscribe(self, *a, **k): pass
    def __getattr__(self, name): return getattr(self.c, name)
    if os.environ.get("NAP"):
        def consume(self, num_messages, timeout):
            out = self.c.consume(num_messages, 0)
            if len(out) < 1000: time.sleep(float(os.environ["NAP"]))
            return out
consumer.assign([TopicPartition("pm.raw.v1", 0, 0)])
consumer = C(consumer)
n = Normalizer(consumer, make(), rollups=make(**{"linger.ms": 1000, "batch.size": 4 << 20})) if new else Normalizer(consumer, make(**{"delivery.report.only.error": True}))
state = {}
def watch():
    while n.records < 7900 + 5000: time.sleep(0.2)
    a, r, t = threads(), n.records, time.monotonic(); n.lag_ms.__init__()
    time.sleep(SECONDS)
    b, r2, d = threads(), n.records, time.monotonic() - t; k = r2 - r
    print(f"{k / d:.0f} records/s; CPU us a record:", {x: round((b[x] - a.get(x, 0)) / k * 1e6, 1) for x in b if b[x] - a.get(x, 0) > 0.02}, "total", round(sum(b[x] - a.get(x, 0) for x in b) / k * 1e6, 1), "lag ms", n.lag_ms.summary(), flush=True)
    os._exit(0)
threading.Thread(target=watch, daemon=True).start()
n.run(lambda: False)
