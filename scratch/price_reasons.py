"""Does the new price check work on Polymarket's real answers? A made-up store is built from the looks
themselves, so the right reason is known for each book. Counts only."""

import json
import re
import sys
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

from pmrt import measure, prices, soccer


class Store:
    """One book, whose price is what the looks say, each from 20 s into its minute on."""

    def __init__(self, had):
        self.had = had

    def query(self, sql):
        if "maxOrNullIf" in sql:
            return json.dumps({"since": 1, "until": 1})
        at = int(re.search(r"ts - (\d+)", sql)[1]) / 1000
        since, until = (int(ms) / 1000 for ms in re.search(r"ts >= (\d+) AND ts < (\d+)", sql).groups())
        rows = [x for x in self.had if x[0] < since][-1:] + [x for x in self.had if since <= x[0] < until]
        return "\n".join(json.dumps({"seconds": t - at, "bid": p, "ask": p}) for t, p in rows)


now = datetime.now(UTC)
filters = {
    "tag_id": soccer.TAG,
    "sports_market_types": list(soccer.KINDS),
    "end_date_min": f"{now:%Y-%m-%dT%H:%M:%SZ}",
    "end_date_max": f"{now + timedelta(days=2):%Y-%m-%dT%H:%M:%SZ}",
}
tokens = []
for page in measure.market_pages(filters):
    for market in page:
        if found := measure.market_tokens(market):
            tokens.append(found[0])
tokens = tokens[:: max(1, len(tokens) // 100)][:100]
mark = int(now.timestamp()) // prices.BUCKET_S * prices.BUCKET_S
for _ in range(prices.MARKS_BACK):
    got = prices.asked(tokens[:8], mark, prices.history)
    if any(v is not None for v in got.values()):
        break
    mark -= prices.BUCKET_S
points = prices.asked(tokens, mark, prices.history)
with ThreadPoolExecutor(prices.AT_ONCE) as pool:
    fine = dict(zip(tokens, pool.map(prices.minutes, tokens, [mark] * len(tokens)), strict=True))
print("mark:", datetime.fromtimestamp(mark, UTC), "tokens:", len(tokens), "with a point:", sum(v is not None for v in points.values()))
sizes = sorted(len(v or []) for v in fine.values())
print("looks per token in 24 hours, least, middle, most:", sizes[0], sizes[len(sizes) // 2], sizes[-1])
found = Counter()
ages = []
for token in tokens:
    theirs, looks = points[token], fine[token]
    if theirs is None or not looks:
        found["no point or no looks"] += 1
        continue
    seen = sorted((p["timestamp"], round(float(p["price"]) * prices.SCALE)) for p in looks if p["resolution_seconds"] == 60)
    had = [(ts + 20, p) for n, (ts, p) in enumerate(seen) if n == 0 or p != seen[n - 1][1]]
    why = prices.explain(Store(had), token, theirs, looks, mark)
    found[f"a true store: {why.reason}"] += 1
    # The book left that price for good 30 minutes before, and Polymarket's looks went on with it
    left = mark - 1800
    frozen = [dict(p, price=theirs / prices.SCALE) if left - 900 <= p["timestamp"] <= mark + 900 else p for p in looks]
    moved = [(t, p) for t, p in had if t < left - 900] + [(left - 900, theirs), (left, (theirs + 100_000) % 1_000_000)]
    why = prices.explain(Store(moved), token, theirs, frozen, mark)
    found[f"a history that stands still: {why.reason}"] += 1
    if why.reason == prices.OLD:
        ages.append(round(why.seconds))
    else:
        rel = sorted((p["timestamp"] - mark, round(float(p["price"]) * prices.SCALE)) for p in frozen if p["resolution_seconds"] == 60)
        near = [(t, p - theirs) for t, p in rel if -3000 <= t <= 1200]
        late = next((t for t, _ in rel if t >= 0), None)
        print("  not old:", why, "first look after the mark:", late, "looks from -3000 to 1200:", len(near),
              "not theirs:", [x for x in near if x[1]][:4], "widths:", Counter(p["resolution_seconds"] for p in looks))
    # A store that stood still while Polymarket's price went on
    stale = [(mark - 80_000, (theirs + 200_000) % 1_000_000)]
    why = prices.explain(Store(stale), token, theirs, looks, mark)
    found[f"a store that stands still: {why.reason}"] += 1
for name, n in sorted(found.items()):
    print(f"{n:>5}  {name}")
print("ages found (made: 1820 s):", Counter(ages).most_common(5))
sys.exit(0)
