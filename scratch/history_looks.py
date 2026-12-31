"""How soon is a look of Polymarket's price history there? Times only."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
import time

from pmrt import measure, prices, soccer

now = datetime.now(UTC)
filters = {
    "tag_id": soccer.TAG,
    "sports_market_types": [soccer.WINNERS, *soccer.KINDS],
    "end_date_min": f"{now:%Y-%m-%dT%H:%M:%SZ}",
    "end_date_max": f"{now + timedelta(days=2):%Y-%m-%dT%H:%M:%SZ}",
}
tokens = []
for page in measure.market_pages(filters):
    for market in page:
        if found := measure.market_tokens(market):
            tokens.append(found[0])
tokens = tokens[:: max(1, len(tokens) // 80)][:80]


def newest(token):
    time.sleep(prices.PAUSE_S)
    asked = time.time()
    points = measure.http_get_json(prices.HISTORY_URL, {"token_id": token, "start": int(asked) - 3600, "bucket_seconds": 60}).get("data") or []
    looks = [p["timestamp"] for p in points if p["resolution_seconds"] == 60]
    exact = [p["timestamp"] for p in points if p["resolution_seconds"] == 0]
    return (round(asked - max(looks)) if looks else None, len(looks), round(asked - max(exact)) if exact else None, max(exact) % 60 if exact else None)


with ThreadPoolExecutor(4) as pool:
    got = list(pool.map(newest, tokens))
print(len(tokens), "tokens")
print("seconds since the newest look's minute began:", sorted(Counter(g[0] // 10 * 10 if g[0] is not None else None for g in got).items(), key=str))
print("looks in the last hour:", sorted(Counter(g[1] for g in got).items()))
print("seconds since the exact last one:", sorted(Counter(g[2] // 5 * 5 if g[2] is not None else None for g in got).items(), key=str))
print("its second within the minute:", sorted(Counter(g[3] for g in got).items(), key=str))
