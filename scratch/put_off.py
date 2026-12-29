"""How many soccer matches are put off? A market on one of them has no result on the day the answer is due (ADR 0035
waits until no more than 1% are open). Matches of the last weeks, by the date in their slug. Counts only."""

from __future__ import annotations

import re
from collections import Counter, defaultdict
from datetime import UTC, datetime, timedelta

from pmrt import measure, soccer

now = datetime.now(UTC)
first, last = now - timedelta(days=45), now - timedelta(days=1)
DATE = re.compile(r"^(.+?)-(\d{4}-\d{2}-\d{2})")


def when(text):
    if not text:
        return None
    text = text.replace(" ", "T").replace("+00", "+00:00") if text.endswith("+00") else text.replace("Z", "+00:00")
    at = datetime.fromisoformat(text)
    return at if at.tzinfo else at.replace(tzinfo=UTC)


matches = {}
for closed in ("true", "false"):
    # A match that was put off has a later end by now, so look for ends long after its date too
    filters = {"tag_id": soccer.TAG, "sports_market_types": soccer.WINNERS, "closed": closed}
    filters |= {"end_date_min": soccer._utc(first), "end_date_max": soccer._utc(now + timedelta(days=150))}
    for page in measure.market_pages(filters):
        for m in page:
            found = DATE.match(m.get("slug") or "")
            if not found:
                continue
            day = datetime.fromisoformat(found[2]).replace(tzinfo=UTC)
            if not first <= day <= last - timedelta(days=1):
                continue
            end, done = when(m.get("endDate")), when(m.get("closedTime"))
            old = matches.setdefault(found[0], {"league": found[1].split("-")[0], "day": day, "open": False, "end": end, "done": done})
            old["open"] |= closed == "false"
            old["done"] = max(filter(None, (old["done"], done)), default=None)

print(f"{len(matches):,} matches dated {first:%Y-%m-%d} to {last - timedelta(days=1):%Y-%m-%d}, on {now:%Y-%m-%d %H:%M} UTC")
kinds = Counter()
late = defaultdict(Counter)
for m in matches.values():
    moved = m["end"] and m["end"] - m["day"] > timedelta(hours=48)
    if m["open"]:
        what = "still open, with a new date" if moved else "still open, on its old date"
    elif m["done"] and m["done"] - m["day"] > timedelta(hours=72):
        what = "closed more than 3 days after its date"
    else:
        what = "closed within 3 days of its date"
    kinds[what] += 1
    if "within" not in what:
        late[what][m["league"]] += 1
for what, n in kinds.most_common():
    print(f"  {what:<42} {n:>6}  {100 * n / len(matches):.1f}%  {dict(late[what].most_common(12))}")

# What the analysis would have met: a month of matches, looked at on the first of the next month
print("\nIf the last day of the sample had been that day: how many matches of the four weeks before it had no result the")
print("morning after, and three days later")
for back in range(2, 16, 3):
    end = (now - timedelta(days=back)).replace(hour=0, minute=0, second=0, microsecond=0)
    sample = [m for m in matches.values() if end - timedelta(days=27) <= m["day"] <= end]
    morning, later = (
        sum(m["open"] or not m["done"] or m["done"] > end + timedelta(days=1, hours=h) for m in sample) for h in (8, 80)
    )
    print(f"  {end:%Y-%m-%d}: of {len(sample):,}: {morning} ({100 * morning / len(sample):.2f}%), {later} ({100 * later / len(sample):.2f}%)")
