"""A mock broker with the synthetic feed on it, at a steady rate, as the capture in the given
checkout writes it: a message for each frame, or for each 10 ms."""
import pickle, sys, time
from confluent_kafka import Producer
RATE = float(sys.argv[1])
sys.path.insert(0, sys.argv[2])
from pmrt.capture import frames
p = Producer({"test.mock.num.brokers": 1, "bootstrap.servers": "x", "compression.type": "zstd", "linger.ms": 50, "batch.size": 1 << 20, "queue.buffering.max.messages": 2_000_000, "log_level": 0})
p.produce("warm", b"x"); p.flush(10)
b = list(p.list_topics(timeout=10).brokers.values())[0]
open("/tmp/bench/broker", "w").write(f"{b.host}:{b.port}")
recs = pickle.load(open("/tmp/bench/norm.pkl", "rb"))
snaps = 7900
together = []
def end():
    if together:
        p.produce("pm.raw.v1", partition=0, value=frames.pack(together), headers=[(frames.ROUND, b"%d" % len(together))]); together.clear()
def send(i, c, payload):
    if hasattr(frames, "pack"):
        together.append(frames.Record(c, c + "s" * 28, i, time.time_ns(), frames.DATA, payload)); return
    p.produce("pm.raw.v1", partition=0, key=c.encode(), value=payload, headers=[("session", b"s" * 32), ("seq", b"%d" % i), ("recv_ns", b"%d" % time.time_ns()), ("kind", b"data")])
time.sleep(4)
print("snapshots", flush=True)
for i, (c, b, _) in enumerate(recs[:snaps]):
    send(i, c, b)
    if i % 20 == 19: end()
    if i % 200 == 199: p.poll(0); time.sleep(0.1)
end(); p.flush(30); print("streaming", flush=True)
start, n = time.monotonic(), 0
while True:
    due = int((time.monotonic() - start) * RATE)
    while n < due and n < len(recs) - snaps:
        c, b, _ = recs[snaps + n]; send(snaps + n, c, b); n += 1
    end(); p.poll(0); time.sleep(0.01)
    if n >= len(recs) - snaps: break
p.flush(30); time.sleep(5)
