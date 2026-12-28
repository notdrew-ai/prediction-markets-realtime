"""How soon is a 12-hour point of Polymarket's price history there? Counts and times only."""

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

from pmrt import measure, prices, soccer

now = datetime.now(UTC)
filters = {
    "tag_id": soccer.TAG,
    "sports_market_types": [soccer.WINNERS, *soccer.KINDS],
    "end_date_min": f"{now:%Y-%m-%dT%H:%M:%SZ}",
    "end_date_max": f"{now + timedelta(days=5):%Y-%m-%dT%H:%M:%SZ}",
}
tokens = []
for page in measure.market_pages(filters):
    for market in page:
        listed = datetime.fromisoformat(market["startDate"])
        if now - listed > timedelta(days=3) and (found := measure.market_tokens(market)):
            tokens.append((float(market.get("volumeNum") or 0), found[0]))
tokens = [token for _, token in sorted(tokens, reverse=True)][:240]
with ThreadPoolExecutor(prices.AT_ONCE) as pool:
    got = list(pool.map(prices.history, tokens))
print("asked at", f"{now:%Y-%m-%d %H:%M} UTC about the", len(tokens), "most traded of them")
kinds = Counter()
newest, exact = Counter(), Counter()
for points in got:
    if not points:
        kinds["nothing" if points is not None else "an error"] += 1
        continue
    kinds["points"] += 1
    buckets = [p["timestamp"] for p in points if p["resolution_seconds"] == prices.BUCKET_S]
    ticks = [p["timestamp"] for p in points if p["resolution_seconds"] == 0]
    newest[f"{datetime.fromtimestamp(max(buckets), UTC):%m-%d %H:%M}" if buckets else "none"] += 1
    exact[f"{datetime.fromtimestamp(max(ticks) // prices.BUCKET_S * prices.BUCKET_S, UTC):%m-%d %H:%M}" if ticks else "none"] += 1
print(dict(kinds))
print("the newest 12-hour point is from:", sorted(newest.items(), reverse=True))
print("the newest exact one falls into the 12 hours from:", sorted(exact.items(), reverse=True))
