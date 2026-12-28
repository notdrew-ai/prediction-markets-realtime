"""How empty soccer's order books are, days before kickoff: counts from Polymarket's public API.

The week-ahead prices that missed in my first project are the middle of the best bid and ask, with
an empty side counted as 0 or $1. This asks for every open soccer market's order book once and
counts, by kind of market and time until kickoff, how many of those middles are 40-50 cents, how
many of these are more than 10 cents wide, and how many have no bid at all. It takes each market's
first outcome, as that project does. It's read-only, and keeps counts, no prices.

    uv run python scripts/empty_books.py --out measurements/<date>-empty-books.json
"""

from __future__ import annotations

import argparse
import json
import re
import time
import urllib.request
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from pmrt import measure

SOCCER = 100350  # Gamma's tag for soccer
BOOKS_URL = "https://clob.polymarket.com/books"
ASK = 200  # books per request
NAMES = {
    "totals": "totals",
    "spreads": "spreads",
    "soccer_team_totals": "team totals",
    "first_half_totals": "first-half totals",
    "moneyline": "match winners",
    "soccer_exact_score": "exact scores",
}
THE_FOUR = ("totals", "spreads", "team totals", "first-half totals")
AHEAD = ((0, 1), (1, 2), (2, 3), (3, 5), (5, 7))  # days until kickoff, from and to
MATCH = re.compile(r"^(.+?-\d{4}-\d{2}-\d{2})")
WIDE = 0.10  # Polymarket stops showing the middle of a wider one


def utc(when: datetime) -> str:
    return when.strftime("%Y-%m-%dT%H:%M:%SZ")


def listing(now: datetime) -> list[dict[str, Any]]:
    """Every open soccer market that kicks off within the time looked at. A listed end is the kickoff."""
    params: dict[str, Any] = {
        "limit": 100,
        "closed": "false",
        "tag_id": SOCCER,
        "sports_market_types": list(NAMES),
        "end_date_min": utc(now),
        "end_date_max": utc(now + timedelta(days=AHEAD[-1][1])),
    }
    markets: list[dict[str, Any]] = []
    while True:
        body = measure.http_get_json(f"{measure.GAMMA_URL}{measure.MARKETS_PATH}", params)
        markets += body.get("markets") or []
        cursor = body.get("next_cursor")
        if not cursor or not body.get("markets"):
            return markets
        params = {**params, "after_cursor": cursor}
        time.sleep(0.2)


def books(tokens: list[str]) -> dict[str, dict[str, Any]]:
    """Each token's order book, now."""
    found: dict[str, dict[str, Any]] = {}
    for start in range(0, len(tokens), ASK):
        body = json.dumps([{"token_id": token} for token in tokens[start : start + ASK]]).encode()
        request = urllib.request.Request(  # noqa: S310 (a constant https URL)
            BOOKS_URL,
            data=body,
            headers={"User-Agent": measure.USER_AGENT, "Content-Type": "application/json"},
        )
        with urllib.request.urlopen(request, timeout=30) as response:  # noqa: S310
            found |= {book["asset_id"]: book for book in json.load(response)}
        time.sleep(0.2)
    return found


def best(levels: list[dict[str, str]], pick: Any) -> float | None:
    return pick((float(level["price"]) for level in levels if float(level["size"]) > 0), default=None)


def look(book: dict[str, Any]) -> tuple[float | None, float, bool]:
    """The middle (None if both sides are empty), how wide the book is, and if anyone bids."""
    bid, ask = best(book.get("bids") or [], max), best(book.get("asks") or [], min)
    low, high = bid or 0.0, 1.0 if ask is None else ask
    return (None if bid is None and ask is None else (low + high) / 2), round(high - low, 6), bid is not None


def count(markets: list[dict[str, Any]], found: dict[str, dict[str, Any]], now: datetime) -> list[dict[str, Any]]:
    groups: dict[tuple[tuple[int, int], str], list[Any]] = defaultdict(list)
    for market in markets:
        tokens = measure.market_tokens(market)
        if not tokens or tokens[0] not in found:
            continue
        kind = NAMES[market["sportsMarketType"]]
        if kind == "match winners" and "end in a draw" in (market.get("question") or "").lower():
            kind = "draws"
        kickoff = datetime.fromisoformat(market["endDate"])
        days = (kickoff - now).total_seconds() / 86_400
        match = MATCH.match(market.get("slug") or "")
        seen = (match[1] if match else market["id"], *look(found[tokens[0]]))
        for low, high in AHEAD:
            if low <= days < high:
                groups[(low, high), kind].append(seen)
                if kind in THE_FOUR:
                    groups[(low, high), "the four"].append(seen)
    rows = []
    for ((low, high), kind), seen in sorted(groups.items()):
        near = [(wide, bids) for _, middle, wide, bids in seen if middle is not None and 0.4 <= middle < 0.5]
        rows.append(
            {
                "days_until_kickoff": f"{low} to {high}",
                "kind": kind,
                "matches": len({match for match, *_ in seen}),
                "markets": len(seen),
                "both_sides_empty": sum(middle is None for _, middle, _, _ in seen),
                "priced_40_to_50": len(near),
                "of_those_wider_than_10_cents": sum(wide > WIDE for wide, _ in near),
                "of_those_nobody_bids": sum(not bids for _, bids in near),
            }
        )
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    now = datetime.now(UTC).replace(microsecond=0)
    markets = listing(now)
    found = books([tokens[0] for tokens in map(measure.market_tokens, markets) if tokens])
    result = {"at": utc(now), "markets_listed": len(markets), "books": len(found), "rows": count(markets, found, now)}
    print(json.dumps(result, indent=1))
    head = "{:<8} {:<18} {:>8} {:>8} {:>8} {:>10} {:>9}"
    print(head.format("days", "kind", "matches", "markets", "40-50c", "over 10c", "no bid"))
    for row in result["rows"]:
        near = row["priced_40_to_50"]
        share = [f"{100 * row[key] / near:.0f}%" if near else "-" for key in ("of_those_wider_than_10_cents", "of_those_nobody_bids")]
        print(head.format(row["days_until_kickoff"], row["kind"], row["matches"], row["markets"], near, *share))
    if args.out:
        args.out.write_text(json.dumps(result, indent=1) + "\n")


if __name__ == "__main__":
    main()
