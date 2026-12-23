"""The longest the normalizer stands still when a minute, a quarter hour or an hour ends, with
one server lane's worth of books (15,800 tokens), all of which changed in the last minute."""
import sys, pickle, time, orjson
sys.path.insert(0, sys.argv[1])
from pmrt.normalize.processor import Processor
recs = pickle.load(open("/tmp/bench/norm.pkl", "rb"))[: 7900 + 50_000]
rows = {}
def emit(kind, row):
    orjson.dumps(row); rows[kind] = rows.get(kind, 0) + 1
p = Processor(emit)
for i, (conn, payload, ts) in enumerate(recs): p.record(conn, "data", payload, ts * 1_000_000, f"s:{i}")
for name, step in (("a minute", 60_000), ("a quarter hour", 900_000), ("an hour", 3_600_000)):
    target = (p.clock // step + 1) * step + p.lateness_ms + 1
    for t in p.tracks.values(): t.depth_written = False
    rows.clear(); worst = total = 0.0
    for ts in range(target, target + 21_000):  # the feed's clock, a millisecond at a time
        a = time.perf_counter(); p._advance(ts); d = time.perf_counter() - a
        worst = max(worst, d); total += d
    print(f"pause {sys.argv[2]} {name:15} longest {worst * 1000:6.1f} ms, in all {total * 1000:5.0f} ms, rows {sum(rows.values())}", flush=True)
