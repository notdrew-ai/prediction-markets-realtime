"""The synthetic feed on a quick mock broker, with event times from this machine's clock (so full
minutes come as they do live), and a second mock broker for the derived rows that answers each
request after RTT ms."""
import pickle, sys, time
from confluent_kafka import Producer
RATE, RTT = float(sys.argv[1]), int(sys.argv[2])
sys.path.insert(0, sys.argv[3])
from pmrt.capture import frames
from pmrt.normalize.derived import TOPICS
def mock(path, **extra):
    p = Producer({"test.mock.num.brokers": 1, "bootstrap.servers": "x", "compression.type": "zstd", "linger.ms": 50, "batch.size": 1 << 20, "queue.buffering.max.messages": 2_000_000, "log_level": 0, **extra})
    p.produce("warm", b"x"); p.flush(20)
    b = list(p.list_topics(timeout=20).brokers.values())[0]
    open(path, "w").write(f"{b.host}:{b.port}")
    return p
import os
out = mock("/tmp/bench/slow/out", **{"test.mock.broker.rtt": RTT})
for t in TOPICS.values(): out.list_topics(t, timeout=20)
p = mock("/tmp/bench/slow/raw")
# The clock is moved so that a full hour comes 45 s into the stream (it starts some 20 s from now)
HOUR = 3600 * 10**9
loaded = time.time_ns() + 20 * 10**9
SHIFT = (loaded // HOUR + 1) * HOUR - (loaded + 45 * 10**9)
recs = pickle.load(open("/tmp/bench/norm.pkl", "rb"))
snaps = 7900
together = []
def end():
    if together:
        p.produce("pm.raw.v1", partition=0, value=frames.pack(together), headers=[(frames.ROUND, b"%d" % len(together))]); together.clear()
def send(i, c, payload):
    at = payload.index(b'"timestamp":"') + 13
    now = b"%d" % ((time.time_ns() + SHIFT) // 1_000_000 - 40)
    payload = payload.replace(payload[at:at + 13], now)
    together.append(frames.Record(c, c + "s" * 28, i, time.time_ns() + SHIFT, frames.DATA, payload))
open("/tmp/bench/slow/shift", "w").write(str(SHIFT))
time.sleep(4)
for i, (c, b, _) in enumerate(recs[:snaps]):
    send(i, c, b)
    if i % 20 == 19: end()
    if i % 200 == 199: p.poll(0); time.sleep(0.1)
end(); p.flush(30); print("streaming", time.strftime("%H:%M:%S", time.gmtime((time.time_ns() + SHIFT) / 1e9)), flush=True)
start, n = time.monotonic(), 0
while n < len(recs) - snaps:
    due = min(int((time.monotonic() - start) * RATE), len(recs) - snaps)
    while n < due:
        c, b, _ = recs[snaps + n]; send(snaps + n, c, b); n += 1
    end(); p.poll(0); time.sleep(0.01)
p.flush(30); time.sleep(60)
