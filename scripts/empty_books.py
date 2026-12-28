"""How empty soccer's order books are, days before kickoff.

A price of 40-50% a week out can be the middle of a book in which nobody bids: Polymarket's history
counts an empty side as 0 or $1. This asks Polymarket's public API for the order book of every open
soccer market of the kinds captured from listing (``pmrt.soccer``), once, and counts by time until
kickoff how many are priced 40-50% that way, how many of those are more than 10 cents wide, and in
how many nobody bids. First outcomes only, as in my first project. It reads, and keeps counts.

    uv run python scripts/empty_books.py --out measurements/<date>-empty-books.json
"""

from __future__ import annotations

import argparse
import json
import time
import urllib.request
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from pmrt import measure, soccer
from pmrt.normalize.book import Book
from pmrt.normalize.derived import CENT
from pmrt.prices import middle

BOOKS_URL = "https://clob.polymarket.com/books"
ASK = 200  # books per request
AHEAD = ((0, 1), (1, 2), (2, 3), (3, 5), (5, 7))  # days until kickoff, from and to
FOUR, WINNERS = "totals, spreads, team totals, first-half totals", "match winners"
WIDE = 10 * CENT  # wider than this, Polymarket's site shows the last trade instead of the middle

Seen = tuple[str, float, Book]  # the match, days until kickoff, and the book


def listing(now: datetime) -> list[dict[str, Any]]:
    """The open markets that kick off in the time looked at (their listed end is the kickoff)."""
    filters = {
        "tag_id": soccer.TAG,
        "sports_market_types": [soccer.WINNERS, *soccer.KINDS],
        "end_date_min": f"{now:%Y-%m-%dT%H:%M:%SZ}",
        "end_date_max": f"{now + timedelta(days=AHEAD[-1][1]):%Y-%m-%dT%H:%M:%SZ}",
    }
    return [market for page in measure.market_pages(filters) for market in page]


def books(tokens: list[str]) -> dict[str, Book]:
    found: dict[str, Book] = {}
    for start in range(0, len(tokens), ASK):
        request = urllib.request.Request(
            BOOKS_URL,
            data=json.dumps([{"token_id": token} for token in tokens[start : start + ASK]]).encode(),
            headers={"User-Agent": measure.USER_AGENT, "Content-Type": "application/json"},
        )
        with urllib.request.urlopen(request, timeout=30) as response:  # noqa: S310
            for listed in json.load(response):
                book = found[listed["asset_id"]] = Book(listed["asset_id"])
                book.load(listed.get("bids") or [], listed.get("asks") or [])
        time.sleep(0.2)
    return found


def count(seen: list[Seen]) -> dict[str, Any]:
    priced = [
        book
        for _, _, book in seen
        if (book.best_bid, book.best_ask) != (None, None)
        and 40 * CENT <= middle(book.best_bid, book.best_ask) < 50 * CENT
    ]
    wide = sum((100 * CENT if b.best_ask is None else b.best_ask) - (b.best_bid or 0) > WIDE for b in priced)
    return {
        "matches": len({match for match, _, _ in seen}),
        "markets": len(seen),
        "priced_40_to_50": len(priced),
        "of_those_wider_than_10_cents": wide,
        "of_those_nobody_bids": sum(book.best_bid is None for book in priced),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    now = datetime.now(UTC).replace(microsecond=0)
    first = {
        tokens[0]: market
        for market in listing(now)
        if (tokens := measure.market_tokens(market)) and "draw" not in (market.get("question") or "").lower()
    }
    seen: dict[str, list[Seen]] = defaultdict(list)
    for token, book in books(list(first)).items():
        market = first[token]
        kind = WINNERS if market["sportsMarketType"] == soccer.WINNERS else FOUR
        days = (datetime.fromisoformat(market["endDate"]) - now).total_seconds() / 86_400
        seen[kind].append((soccer.match_of(market["slug"]), days, book))
    result = {"at": f"{now:%Y-%m-%dT%H:%M:%SZ}", "markets_listed": len(first), "kinds": {}}
    line = "{:<14} {:>8} {:>8} {:>15} {:>18} {:>15}"
    for kind in (FOUR, WINNERS):
        print(f"\n{kind}")
        print(
            line.format(
                "kickoff in", "matches", "markets", "priced 40-50%", "over 10 cents wide", "nobody bids"
            )
        )
        result["kinds"][kind] = {}
        for low, high in reversed(AHEAD):
            found = count([one for one in seen[kind] if low <= one[1] < high])
            name = f"{low} to {high} days"
            result["kinds"][kind][name] = found
            shares = (
                f"{100 * found[key] / found['priced_40_to_50']:.0f}%" if found["priced_40_to_50"] else "-"
                for key in ("of_those_wider_than_10_cents", "of_those_nobody_bids")
            )
            print(line.format(name, found["matches"], found["markets"], found["priced_40_to_50"], *shares))
    print(json.dumps(result))
    if args.out:
        args.out.write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()
