"""CPU per frame of capture's service classes as they are in the given checkout."""
import asyncio, os, ssl, sys, time, logging
sys.path.insert(0, sys.argv[5])
import uvloop
import pmrt.capture.connection as c
from pmrt.capture.connection import Connection
from pmrt.capture.metrics import Metrics
from pmrt.capture.service import CaptureService
from pmrt.capture.sinks import KafkaSink
from pmrt import measure
PORT, CONNS, SECONDS, PAUSE = int(sys.argv[1]), int(sys.argv[2]), float(sys.argv[3]), float(sys.argv[4])
def threads():
    out = {}
    for t in os.listdir("/proc/self/task"):
        f = open(f"/proc/self/task/{t}/stat").read(); name = f[f.index("(") + 1:f.rindex(")")]; r = f[f.rindex(")") + 2:].split()
        k = name if int(t) != os.getpid() else "main"; out[k] = out.get(k, 0) + (int(r[11]) + int(r[12])) / os.sysconf("SC_CLK_TCK")
    return out
async def main():
    metrics = Metrics()
    from confluent_kafka import Producer
    conf = {"test.mock.num.brokers": 1, "bootstrap.servers": "x", "acks": "all", "enable.idempotence": True, "compression.type": "zstd", "linger.ms": 50, "batch.size": 1 << 20, "message.max.bytes": 4 << 20, "queue.buffering.max.kbytes": 256 << 10, "queue.buffering.max.messages": 1_000_000, "log_level": 0}
    if hasattr(KafkaSink, "_pack"): conf |= {"linger.ms": 0}; [conf.pop(k) for k in ("batch.size", "queue.buffering.max.kbytes", "queue.buffering.max.messages")]
    import inspect
    every = {"on_delivery_every": 16} if "on_delivery_every" in inspect.signature(KafkaSink).parameters else {}
    sink = KafkaSink(Producer(conf), "pm.raw.v1", on_delivery=metrics.delivered, **every)
    ctx = ssl.create_default_context(cafile="/tmp/bench/cert.pem")
    kw = {}
    if hasattr(c, "_tls"): c._tls = lambda: ctx; kw["pause_s"] = PAUSE / 1000
    else:
        orig = c.connect; c.connect = lambda url, **k: orig(url, ssl=ctx, **k)
    tokens = [f"t{i}" for i in range(CONNS)]
    u = measure.Universe(tokens=tokens, token_category={}, token_market={t: t for t in tokens}, market_slug={})
    s = CaptureService(sink, lambda: u, max_tokens=1, refresh_s=3600, stagger_s=0.02, url=f"wss://localhost:{PORT}/", events=metrics, on_stats=metrics.sink_stats, **kw)
    stop = asyncio.Event(); task = asyncio.create_task(s.run(stop))
    await asyncio.sleep(6)
    total = lambda: sum(x.session.data_records for x in s.connections if x.session)
    t0, a, f0 = time.monotonic(), threads(), total()
    await asyncio.sleep(SECONDS)
    b, d, n = threads(), time.monotonic() - t0, total() - f0
    print(f"pause {PAUSE:.0f} ms: {n / d:.0f} frames/s; CPU us a frame:", {k: round((b[k] - a.get(k, 0)) / n * 1e6, 1) for k in b if b[k] - a.get(k, 0) > 0.02}, "total", round(sum(b[k] - a.get(k, 0) for k in b) / n * 1e6, 1), flush=True)
    os._exit(0)
logging.basicConfig(level="ERROR"); uvloop.run(main())
