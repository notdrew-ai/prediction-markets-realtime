"""Other sports use the same names for their kinds of markets as soccer does. How can the store, which doesn't
know Polymarket's tags, tell a soccer match from another one? Counts only."""

from __future__ import annotations

from collections import Counter, defaultdict
from datetime import UTC, datetime

from pmrt import measure, soccer

FOUR = list(soccer.KINDS)
FIVE = [soccer.WINNERS, *FOUR]
now = datetime.now(UTC)


def rows(filters):
    for page in measure.market_pages(filters):
        for m in page:
            tokens = measure.market_tokens(m)
            if not tokens:
                continue
            info = measure.market_info(m, tokens)
            yield str(m["id"]), {
                "league": info["category"],
                "kind": info["kind"] or "",
                "match": soccer.match_of(info["slug"] or ""),
                "draw": "end in a draw" in (info["question"] or "").lower(),
                "first": (info["outcomes"] or [None])[0],
            }


def tagged():
    return set(dict(rows({"tag_id": soccer.TAG, "sports_market_types": FIVE})))


# Its list before and after, since matches end in between
is_soccer = tagged()
traded = dict(rows({"volume_num_min": 1000}))
winners, four = (dict(rows(filters)) for filters in soccer.listings(now))
is_soccer |= tagged()
store = traded | winners | four  # what capture has now
print(f"{now:%Y-%m-%d %H:%M} UTC. Open markets that capture has: {len(store):,}, {len(traded):,} of them with $1,000 traded")

draws = {m["match"] for m in store.values() if m["kind"] == soccer.WINNERS and m["draw"]}
cricket = {m["league"] for m in store.values() if m["kind"].startswith("cricket")}


def by_a_draw(m):
    return m["match"] in draws


def rule(m):
    return m["match"] in draws and m["league"] not in cricket


groups = (
    ("totals, spreads, team totals and first-half totals", lambda m: m["kind"] in FOUR),
    ("match winners", lambda m: m["kind"] == soccer.WINNERS and m["first"] == "Yes" and not m["draw"]),
)
for what, wanted in groups:
    asked = {i: m for i, m in store.items() if wanted(m)}
    theirs = {i for i in asked if i in is_soccer}
    others = Counter(asked[i]["league"] for i in asked if i not in is_soccer)
    print(f"\n{what}, by name: {len(asked):,}")
    print(f"  with Polymarket's soccer tag: {len(theirs):,}. Without it: {sum(others.values())} {dict(others.most_common())}")
    for name, of in (("its match has a market on a draw", by_a_draw), ("... and its league has no kind called cricket_...", rule)):
        taken = {i for i, m in asked.items() if of(m)}
        wrong = Counter(asked[i]["league"] for i in taken - theirs)
        left = Counter(asked[i]["league"] for i in theirs - taken)
        print(f"  {name}: {len(taken):,}. Not soccer: {sum(wrong.values())} {dict(wrong)}. Soccer left out: {sum(left.values())} {dict(left)}")

print("\nThe four kinds, by league: with the soccer tag, and without")
by = defaultdict(lambda: [0, 0])
for i, m in store.items():
    if m["kind"] in FOUR:
        by[m["league"]][i not in is_soccer] += 1
for league, (yes, no) in sorted(by.items(), key=lambda p: -sum(p[1])):
    print(f"  {league:<12} {yes:>6} {no:>6}")
