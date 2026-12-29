"""Do other sports use the same names for their kinds of markets as soccer does? And how can the store, which
doesn't know Gamma's tags, tell a soccer match from another one? Counts only."""

from __future__ import annotations

from collections import Counter, defaultdict
from datetime import UTC, datetime

from pmrt import measure, soccer

FOUR = list(soccer.KINDS)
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
                "kind": info["kind"],
                "match": soccer.match_of(info["slug"] or ""),
                "draw": "draw" in (info["question"] or "").lower(),
                "volume": float(m.get("volumeNum") or 0),
                "outcomes": len(tokens),
                "first": (info["outcomes"] or [None])[0],
            }


traded = dict(rows({"volume_num_min": 1000}))
winners, four = (dict(rows(filters)) for filters in soccer.listings(now))
tagged = dict(rows({"tag_id": soccer.TAG, "sports_market_types": [soccer.WINNERS, *FOUR]}))
store = traded | winners | four  # what capture has now
is_soccer = set(tagged)
print(f"{now:%Y-%m-%d %H:%M} UTC: {len(traded)} markets with $1,000, {len(winners)} match winners, {len(four)} of the four kinds,")
print(f"{len(store)} together; {len(tagged)} open markets of the five kinds have soccer's tag")

print("\nOf the five kinds, what the store has, by league: with soccer's tag, without it")
by = defaultdict(lambda: defaultdict(Counter))
for i, m in store.items():
    if m["kind"] in (soccer.WINNERS, *FOUR):
        by[m["league"]][i in is_soccer][m["kind"]] += 1
for league, found in sorted(by.items(), key=lambda p: -sum(sum(c.values()) for c in p[1].values())):
    print(f"  {league:<14} soccer: {dict(found[True])}   not: {dict(found[False])}")

soccer_leagues = {m["league"] for m in store.values() if (m["kind"] or "").startswith("soccer")}
soccer_matches = {m["match"] for m in store.values() if (m["kind"] or "").startswith("soccer")}
draw_matches = {m["match"] for m in store.values() if m["kind"] == soccer.WINNERS and m["draw"]}
draw_leagues = {m["league"] for m in store.values() if m["kind"] == soccer.WINNERS and m["draw"]}
rules = {
    "the league has a kind called soccer_...": lambda m: m["league"] in soccer_leagues,
    "the match has a kind called soccer_...": lambda m: m["match"] in soccer_matches,
    "the match has a draw": lambda m: m["match"] in draw_matches,
    "the league has a draw": lambda m: m["league"] in draw_leagues,
    "no rule": lambda m: True,
}
for what, kinds, first in (("the four kinds", FOUR, None), ("match winners (Yes, no draw)", [soccer.WINNERS], "Yes")):
    asked = {i: m for i, m in store.items() if m["kind"] in kinds and (first is None or (m["first"] == first and not m["draw"]))}
    print(f"\n{what}: {len(asked)}, {sum(i in is_soccer for i in asked)} of them soccer's by its tag")
    for name, rule in rules.items():
        wrong_in = [i for i, m in asked.items() if rule(m) and i not in is_soccer]
        wrong_out = [i for i, m in asked.items() if not rule(m) and i in is_soccer]
        print(
            f"  {name:<42} takes {sum(map(rule, asked.values())):>6}: {len(wrong_in)} that aren't soccer"
            f" {dict(Counter(asked[i]['league'] for i in wrong_in).most_common(8))}, leaves out {len(wrong_out)}"
            f" {dict(Counter(asked[i]['league'] for i in wrong_out).most_common(8))}"
        )

print("\nAll kinds with $1,000 and their leagues' number, the most first")
kinds = defaultdict(set)
count = Counter()
for m in traded.values():
    if m["kind"]:
        count[m["kind"]] += 1
        kinds[m["kind"]].add(m["league"])
for kind, n in count.most_common(60):
    print(f"  {kind:<34} {n:>6}  in {len(kinds[kind])}: {sorted(kinds[kind])[:14]}")
