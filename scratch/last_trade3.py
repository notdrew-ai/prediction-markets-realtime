"""One-off: what the listing API says for lastTradePrice in markets that never traded. Counts only."""

import json
import time
from collections import Counter

from pmrt import measure

out, never = Counter(), Counter()
for name, extra in (("soccer winners", {"tag_id": 100350, "sports_market_types": "moneyline"}), ("volume of $1,000 or more", {"volume_num_min": 1000})):
    cursor, pages = None, 0
    while pages < 60:
        params = {"limit": 100, "closed": "false", **extra} | ({"after_cursor": cursor} if cursor else {})
        body = measure.http_get_json(measure.GAMMA_URL + measure.MARKETS_PATH, params)
        for m in body.get("markets") or []:
            v, p = float(m.get("volumeNum") or 0), m.get("lastTradePrice")
            kind = "absent" if p is None else "0" if float(p) == 0 else "1" if float(p) == 1 else "0.5" if float(p) == 0.5 else "a price"
            out[f"{name}: {'never traded' if v == 0 else 'traded'}, lastTradePrice {kind}"] += 1
            if v == 0 and kind == "a price" and m.get("bestBid") is not None and m.get("bestAsk") is not None:
                never["the middle" if abs((float(m["bestBid"]) + float(m["bestAsk"])) / 2 - float(p)) < 0.0051 else "not the middle"] += 1
        cursor, pages = body.get("next_cursor"), pages + 1
        if not cursor or not body.get("markets"):
            break
        time.sleep(0.2)
print(json.dumps({"lastTradePrice": dict(sorted(out.items())), "never traded, with a price": dict(never)}, indent=1))
