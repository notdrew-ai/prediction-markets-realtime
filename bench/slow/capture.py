"""Capture's Kafka sender, as it is in the given checkout, against a mock broker that answers each
request after so many ms: rounds of frames every 10 ms, into one partition, as on the server.
  capture.py <src> <answers after, ms> <frames a second> <seconds>"""
import os, sys, time, json
sys.path.insert(0, sys.argv[1])
rtt, rate, seconds = int(sys.argv[2]), int(sys.argv[3]), float(sys.argv[4])
import confluent_kafka
mock = confluent_kafka.Producer({"test.mock.num.brokers": 1, "test.mock.broker.rtt": rtt, "bootstrap.servers": "x", "log_level": 0})
mock.produce("warm", b"x"); mock.flush(20)
b = list(mock.list_topics(timeout=20).brokers.values())[0]
sent = {"requests": 0}
def heard(text):
    sent["requests"] = sum(x["req"].get("Produce", 0) for x in json.loads(text)["brokers"].values())
class OnePartition(confluent_kafka.Producer):
    def __init__(self, config): super().__init__(config | {"log_level": 0, "statistics.interval.ms": 1000, "stats_cb": heard})
    def produce(self, topic, **k): super().produce(topic, partition=0, **k)
confluent_kafka.Producer = OnePartition
from pmrt.capture import frames
from pmrt.capture.sinks import KafkaSink
delays, new = [], hasattr(KafkaSink, "_pack")
sink = KafkaSink.connect(f"{b.host}:{b.port}", "pm.raw.v1", on_delivery=lambda first: delays.append(time.time() - first.recv_ns / 1e9))
import pickle
feed = [p for _, p, _ in pickle.load(open("/tmp/bench/norm.pkl", "rb"))[7900:7900 + 60_000]]
def threads():
    out = {}
    for t in os.listdir("/proc/self/task"):
        f = open(f"/proc/self/task/{t}/stat").read(); name = f[f.index("(") + 1:f.rindex(")")]; r = f[f.rindex(")") + 2:].split()
        out[(name, t)] = (int(r[11]) + int(r[12])) / os.sysconf("SC_CLK_TCK")
    return out
n, polled = 0, 0.0
def run(seconds):
    global n, polled
    start = time.monotonic(); first = n
    while (now := time.monotonic()) < start + seconds:
        due = first + int((now - start) * rate)
        while n < due:
            sink.send(frames.Record("c%03d" % (n % 33), "s" * 32, n, time.time_ns(), frames.DATA, feed[n % len(feed)])); n += 1
        sink.end_round()
        if now - polled >= 0.05: sink.poll(); polled = now  # as the service does
        time.sleep(0.01)
run(6); delays.clear(); a, r, t = threads(), sent["requests"], time.monotonic()
run(seconds); z, d = threads(), time.monotonic() - t
delays.sort()
cpu = {}
for (name, i), v in z.items(): cpu[name] = cpu.get(name, 0) + (v - a.get((name, i), 0)) / d
q = lambda p: round(delays[min(len(delays) - 1, int(len(delays) * p))], 2)
s = sink.stats()
print(f"{'new' if new else 'old'}, {rate}/s, answers after {rtt} ms: received to in the broker p50 {q(.5)} p99 {q(.99)} max {q(1)} s; {(sent['requests'] - r) / d:.0f} requests/s; most waiting in capture {s['max_overflow_bytes_seen'] / 1e6:.1f} MB; still to deliver {s['sent'] - s['delivered']}; cores", {k: round(v, 2) for k, v in sorted(cpu.items(), key=lambda x: -x[1]) if v >= 0.005}, flush=True)
os._exit(0)
