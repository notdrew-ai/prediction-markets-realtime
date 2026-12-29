"""The soccer markets captured from the day they're listed, whatever they've traded (ADR 0033).

A week before kickoff, prices of soccer's totals, spreads, team totals and first-half totals miss
by far, and match winners don't: that's what my first project found. Almost none of them has traded
$1,000 by then, so capture lists them apart from the rest (``listings``). Match winners come along
to compare with.

    python -m pmrt.soccer

says for each kind how many of the markets that kick off within six days are on Polymarket's list,
and how many of those have a book in the store. And whether the store can tell soccer from other sports,
which call their totals and spreads the same (``pm.soccer_markets``). The Server workflow's ``data``
runs it (infra/vm/data.sh). Counts only.
"""

from __future__ import annotations

import os
import re
import sys
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from pmrt import measure

if TYPE_CHECKING:  # capture imports this module, and has nothing to do with the store
    from pmrt.sink.clickhouse import ClickHouseHttp

TAG = 100350  # Gamma's, for soccer
WINNERS = "moneyline"  # "Will X win on DATE?" and the draw
KINDS = {  # what Gamma calls them, and what they're called here
    "totals": "totals",
    "spreads": "spreads",
    "soccer_team_totals": "team totals",
    "first_half_totals": "first-half totals",
}
# Around kickoff, which is their listed end. They close two to four hours after it, and one that
# left the listing before that would wait for its result. Without a start there are also some from
# matches played months ago that never closed.
BEHIND, AHEAD = timedelta(hours=6), timedelta(days=8)

MATCH = re.compile(r"^.+?-\d{4}-\d{2}-\d{2}")  # the same for all of a match's markets
SOON = timedelta(days=6)
QUARTER_S = 900
WRITTEN_S = 180  # a quarter hour's books are in the store by then


def listings(now: datetime) -> tuple[dict[str, Any], ...]:
    """Gamma's filters for each of the two listings."""
    window = {"end_date_min": _utc(now - BEHIND), "end_date_max": _utc(now + AHEAD)}
    return (
        {"tag_id": TAG, "sports_market_types": WINNERS},
        {"tag_id": TAG, "sports_market_types": list(KINDS), **window},
    )


def _utc(when: datetime) -> str:
    return when.strftime("%Y-%m-%dT%H:%M:%SZ")


def match_of(slug: str) -> str:
    """The match a market is about: its slug up to the date."""
    found = MATCH.match(slug)
    return found[0] if found else slug


def listed(now: datetime, get_json: measure.JsonGetter | None = None) -> dict[str, tuple[str, str]]:
    """The markets that kick off within six days: condition id -> kind and match."""
    filters = {
        "tag_id": TAG,
        "sports_market_types": [WINNERS, *KINDS],
        "end_date_min": _utc(now),
        "end_date_max": _utc(now + SOON),
    }
    return {
        market["conditionId"]: (
            KINDS.get(market.get("sportsMarketType"), "match winners"),
            match_of(market.get("slug") or ""),
        )
        for page in measure.market_pages(filters, get_json)
        for market in page
        if market.get("conditionId") and measure.market_tokens(market)
    }


def stored(clickhouse: ClickHouseHttp, at_s: int) -> set[str]:
    """The markets of those kinds whose first outcome has a book from this quarter hour."""
    kinds = ", ".join(f"'{kind}'" for kind in (WINNERS, *KINDS))
    text = clickhouse.query(
        f"SELECT DISTINCT market FROM pm.books_15m WHERE at = {at_s * 1000} "  # noqa: S608 (constants)
        f"AND asset_id IN (SELECT asset_id FROM pm.outcomes WHERE outcome_index = 0 AND kind IN ({kinds})) "
        "FORMAT TSV"
    )
    return set(text.split())


def taken(clickhouse: ClickHouseHttp, now: datetime) -> dict[str, str]:
    """The markets that kick off within six days and that the analysis takes for soccer's: which
    kind each one is."""
    first, last = (int(when.timestamp() * 1000) for when in (now, now + SOON))
    text = clickhouse.query(
        f"SELECT market, kind FROM pm.soccer_markets WHERE end_ts >= {first} AND end_ts < {last} FORMAT TSV"  # noqa: S608
    )
    return dict(line.split("\t") for line in text.splitlines())


def told_apart(
    on_the_list: dict[str, tuple[str, str]], in_the_store: set[str], ours: dict[str, str]
) -> list[str]:
    """Whether the analysis takes the right ones."""
    four = {condition for condition, (kind, _) in on_the_list.items() if kind != "match winners"}
    mine = {condition for condition, kind in ours.items() if kind in KINDS}
    winners = set(ours) - mine
    return [
        "Taken for soccer's by the analysis (pm.soccer_markets):",
        f"  of the four kinds {len(mine):,}, {len(mine - four):,} of them not on that list;"
        f" left out {len((four & in_the_store) - mine):,}",
        f"  match winners {len(winners):,}, {len(winners - set(on_the_list)):,} of them not on that list",
    ]


def table(on_the_list: dict[str, tuple[str, str]], in_the_store: set[str]) -> list[str]:
    markets: dict[str, list[int]] = defaultdict(lambda: [0, 0])
    matches: dict[str, tuple[set[str], set[str]]] = defaultdict(lambda: (set(), set()))
    for condition, (kind, match) in on_the_list.items():
        for group in (kind, "the four together") if kind != "match winners" else (kind,):
            markets[group][0] += 1
            matches[group][0].add(match)
            if condition in in_the_store:
                markets[group][1] += 1
                matches[group][1].add(match)
    line = "{:<18} {:>8} {:>13} {:>7} {:>8} {:>13}"
    lines = [line.format("kind", "markets", "in the store", "%", "matches", "in the store")]
    for kind in (*KINDS.values(), "the four together", "match winners"):
        there, have = markets[kind]
        share = f"{100 * have / there:.1f}" if there else "-"
        lines.append(line.format(kind, there, have, share, len(matches[kind][0]), len(matches[kind][1])))
    return lines


def main() -> int:
    from pmrt.sink.clickhouse import ClickHouseHttp

    now = datetime.now(UTC)
    at_s = (int(now.timestamp()) - WRITTEN_S) // QUARTER_S * QUARTER_S
    clickhouse = ClickHouseHttp(
        os.environ.get("CLICKHOUSE_URL", "http://127.0.0.1:8123"),
        os.environ.get("CLICKHOUSE_USER", "pmrt"),
        os.environ.get("CLICKHOUSE_PASSWORD", ""),
    )
    print(f"Soccer markets that kick off within {SOON.days} days: on Polymarket's list now, and with")
    print(f"a book in the store from {datetime.fromtimestamp(at_s, UTC):%H:%M} UTC")
    on_the_list, in_the_store = listed(now), stored(clickhouse, at_s)
    print("\n".join(table(on_the_list, in_the_store)))
    print("\n".join(told_apart(on_the_list, in_the_store, taken(clickhouse, now))))
    return 0


if __name__ == "__main__":
    sys.exit(main())
