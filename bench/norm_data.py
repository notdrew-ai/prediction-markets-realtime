"""Raw records shaped like the real feed: a snapshot per token, then price changes (two tokens
a market, about 2.7 entries), best_bid_ask events and a few trades."""
import random, orjson, pickle, sys
random.seed(3)
MARKETS, N = int(sys.argv[1]), int(sys.argv[2])
def tok(): return str(random.randint(10**76, 10**77 - 1))
def hx(n): return "".join(random.choices("0123456789abcdef", k=n))
t0 = 1_797_979_200_000
class M: pass
ms = []
out = []
def px(p): return ("%.3f" % (p / 1000)).rstrip("0") if p % 10 else "%.2f" % (p / 1000)
for i in range(MARKETS):
    m = M(); m.id = "0x" + hx(64); m.a, m.b = tok(), tok(); m.mid = random.randint(60, 940); m.epoch = str(random.randint(10**12, 10**13)); m.seq = {m.a: 10, m.b: 10}
    m.book = {m.a: ({}, {}), m.b: ({}, {})}
    tick = 10 if 40 < m.mid < 960 else 1
    m.tick = tick; m.mid = m.mid // tick * tick
    for k in range(1, 32):
        s = round(random.uniform(5, 5000), 2)
        if m.mid - k * tick > 0: m.book[m.a][0][m.mid - k * tick] = s; m.book[m.b][1][1000 - (m.mid - k * tick)] = s
        if m.mid + k * tick < 1000: m.book[m.a][1][m.mid + k * tick] = s; m.book[m.b][0][1000 - (m.mid + k * tick)] = s
    ms.append(m)
    frame = [{"event_type": "book", "market": m.id, "asset_id": x, "timestamp": str(t0), "hash": hx(40), "epoch": m.epoch, "seq": 10, "tick_size": "0.01", "version": 1, "last_trade_price": px(m.mid),
              "bids": [{"price": px(p), "size": str(s)} for p, s in sorted(m.book[x][0].items())], "asks": [{"price": px(p), "size": str(s)} for p, s in sorted(m.book[x][1].items(), reverse=True)]} for x in (m.a, m.b)]
    out.append(("c%03d" % (i * 32 // MARKETS), orjson.dumps(frame), t0 + i // 50))
weights = [1 / (i + 5) ** 0.8 for i in range(MARKETS)]
picks = random.choices(range(MARKETS), weights, k=N)
t = t0 + 5000
for n, i in enumerate(picks):
    m = ms[i]; t += 1 if n % 5 == 0 else 0
    r = random.random()
    conn = "c%03d" % (i * 32 // MARKETS)
    def best(x):
        b, a = m.book[x]; return px(max(b)) if b else "0", px(min(a)) if a else "1"
    if r < 0.07:
        bb, ba = best(m.a)
        out.append((conn, orjson.dumps({"market": m.id, "asset_id": m.a, "best_bid": bb, "best_ask": ba, "spread": "0.01", "timestamp": str(t), "event_type": "best_bid_ask"}), t + 40)); continue
    if r < 0.0715:
        out.append((conn, orjson.dumps({"market": m.id, "asset_id": m.a, "price": px(m.mid), "size": "12.5", "fee_rate_bps": "0", "side": "BUY", "timestamp": str(t), "event_type": "last_trade_price", "transaction_hash": "0x" + hx(64)}), t + 40)); continue
    entries = []
    for _ in range(random.choices([1, 2, 3, 6], [85, 10, 3, 2])[0]):
        k = random.choices([1, 2, 3, 5, 8, 13], [17, 20, 20, 15, 15, 13])[0]; buy = random.random() < 0.5; p = m.mid - k * m.tick if buy else m.mid + k * m.tick
        if not 0 < p < 1000: continue
        s = 0 if random.random() < 0.25 else round(random.uniform(5, 5000), 2)
        for x, q, side in ((m.a, p, 0 if buy else 1), (m.b, 1000 - p, 1 if buy else 0)):
            bk = m.book[x][side]
            if s: bk[q] = s
            else: bk.pop(q, None)
            m.seq[x] += 1
            entries.append((x, q, side, s, m.seq[x]))
    if not entries: continue
    changes = []
    for x, q, side, s, seq in entries:
        bb, ba = best(x); changes.append({"asset_id": x, "price": px(q), "size": str(s) if s else "0", "side": "BUY" if side == 0 else "SELL", "hash": hx(40), "best_bid": bb, "best_ask": ba, "epoch": m.epoch, "seq": seq})
    out.append((conn, orjson.dumps({"market": m.id, "price_changes": changes, "timestamp": str(t), "event_type": "price_change"}), t + 40))
pickle.dump(out, open("/tmp/bench/norm.pkl", "wb"))
print(len(out), "records, mean bytes", sum(len(p) for _, p, _ in out[MARKETS:]) / (len(out) - MARKETS), "span s", (t - t0) / 1000)
