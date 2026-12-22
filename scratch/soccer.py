"""One-off: how much of soccer's "Will X win on DATE?" the $1,000 cutoff leaves out a week
before kickoff. Counts only."""
import json, re, statistics, time
from collections import Counter, defaultdict
from datetime import UTC, datetime
from pmrt import measure

NOW = datetime.now(UTC)
WIN = re.compile(r"^Will .+ win on 20\d\d-\d\d-\d\d\?$")

def pages(params, cap=3000):
    cursor, n, started = None, 0, time.monotonic()
    while n < cap:
        body = measure.http_get_json(f"{measure.GAMMA_URL}{measure.MARKETS_PATH}", params if cursor is None else {**params, "after_cursor": cursor})
        markets = body.get("markets") or []
        n += 1
        yield from markets
        cursor = body.get("next_cursor")
        if not cursor or not markets:
            break
        time.sleep(0.2)
    print(f"  {n} pages in {time.monotonic() - started:.0f} s")

def when(text):
    if not text: return None
    try: t = datetime.fromisoformat(text.replace(" ", "T"))
    except ValueError: return None
    return t if t.tzinfo else t.replace(tzinfo=UTC)

def describe(name, params):
    print(f"== {name}")
    rows = list(pages(params))
    print("  markets", len(rows), "with a book", sum(bool(measure.market_tokens(m)) for m in rows))
    print("  types", Counter(m.get("sportsMarketType") for m in rows).most_common(12))
    win = [m for m in rows if WIN.match(m.get("question") or "") and measure.market_tokens(m)]
    print("  'Will X win on DATE?' with a book:", len(win), "types", Counter(m.get("sportsMarketType") for m in win).most_common(5))
    buckets = defaultdict(list)
    lead = []
    for m in win:
        end = when(m.get("endDate"))
        made = when(m.get("startDate") or m.get("createdAt")) 
        if end is None: continue
        days = (end - NOW).total_seconds() / 86400
        b = "past" if days < 0 else "0-1" if days < 1 else "1-3" if days < 3 else "3-7" if days < 7 else "7-14" if days < 14 else "14-30" if days < 30 else "30+"
        buckets[b].append(float(m.get("volumeNum") or 0))
        if made and days < 1.5: lead.append((end - made).total_seconds() / 86400)
    for b in ("past", "0-1", "1-3", "3-7", "7-14", "14-30", "30+"):
        v = sorted(buckets[b])
        if v: print(f"  {b:>6} days to kickoff: {len(v):5} markets, {sum(x >= 1000 for x in v):5} with $1,000+, {sum(x >= 100 for x in v):5} with $100+, median ${statistics.median(v):.0f}")
    if lead: print("  listed how long before kickoff (markets kicking off soon): days, quartiles", [round(x, 1) for x in statistics.quantiles(lead, n=4)], "n", len(lead))
    print("  leagues, 7-14 days out:", Counter(measure.market_category(m) for m in win if (e := when(m.get("endDate"))) and 7 <= (e - NOW).total_seconds() / 86400 < 14).most_common(25))
    return rows

for name, params in {
    "moneyline, soccer tag": {"limit": 100, "closed": "false", "sports_market_types": "moneyline", "tag_id": 100350},
    "moneyline, any sport": {"limit": 100, "closed": "false", "sports_market_types": "moneyline"},
    "soccer tag": {"limit": 100, "closed": "false", "tag_id": 100350},
}.items():
    try:
        describe(name, params)
    except Exception as exc:
        print("  failed:", repr(exc)[:300])
