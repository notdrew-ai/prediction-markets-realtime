"""How many of the markets that closed on a day did the store miss, and why?

Capture takes a market once it has traded $1,000, and looks every 5 minutes. One that gets there and
closes in between is never seen. This asks Polymarket for every market that closed on a day with that
much traded, looks which of them the store has, and for 50 of the others when they passed the $1,000.

    python -m pmrt.missed [--day 2026-12-27]

The Server workflow's ``data`` runs it for the day before (infra/vm/data.sh). Counts and minutes only.

What Polymarket calls volume counts a share as a dollar, whatever was paid for it. So does this.
"""

from __future__ import annotations

import argparse
import os
import random
import sys
import time
from datetime import UTC, date, datetime, timedelta
from typing import Any

from pmrt import measure
from pmrt.sink.clickhouse import ClickHouseHttp

TRADES_URL = "https://data-api.polymarket.com/v2/trades"
TRADED = 1_000
LOOK_AT = 50  # of the missing ones
SOON_MIN = 6  # a market has to be over it for this long to be sure that a listing sees it
PAUSE_S = 0.25


def when(text: Any) -> datetime | None:
    """A time as Gamma writes it: "2026-12-27 17:10:26.737346+00", or with a T and a Z."""
    try:
        at = datetime.fromisoformat(text)
    except (TypeError, ValueError):
        return None
    return at if at.tzinfo else at.replace(tzinfo=UTC)


def closed_on(day: date, get_json: measure.JsonGetter | None = None) -> dict[str, dict[str, Any]]:
    """Every market that closed on that day (UTC) and had traded $1,000, by its condition id."""
    start = datetime(day.year, day.month, day.day, tzinfo=UTC)
    newest_first = {
        "closed": "true",
        "volume_num_min": TRADED,
        "order": "closedTime",
        "ascending": "false",
    }
    found = {}
    for page in measure.market_pages(newest_first, get_json):
        times = {market["conditionId"]: when(market.get("closedTime")) for market in page}
        found |= {
            market["conditionId"]: market
            for market in page
            if (at := times[market["conditionId"]]) and start <= at < start + timedelta(days=1)
        }
        known = [at for at in times.values() if at]
        if known and max(known) < start:
            break
    return found


def stored(clickhouse: ClickHouseHttp) -> set[str]:
    return set(
        clickhouse.query(
            "SELECT DISTINCT market FROM pm.lifecycle WHERE kind = 'market_closed' FORMAT TSV"
        ).split()
    )


def trades(condition: str, get_json: measure.JsonGetter) -> list[tuple[float, float]]:
    """When something was traded, and how many shares."""
    out: list[tuple[float, float]] = []
    cursor = None
    while True:
        params = {"condition": condition, "limit": 500} | ({"cursor": cursor} if cursor else {})
        body = get_json(TRADES_URL, params)
        out += [(float(trade["timestamp"]), float(trade["size"])) for trade in body.get("data") or []]
        pages = body.get("pagination") or {}
        cursor = pages.get("next_cursor")
        if not pages.get("has_more") or not cursor:
            return sorted(out)


def minutes_left(market: dict[str, Any], traded: list[tuple[float, float]]) -> float | None:
    """How long the market was still open once it had passed $1,000."""
    closed, total = when(market.get("closedTime")), 0.0
    for at, size in traded:
        total += size
        if closed and total >= TRADED:
            return (closed.timestamp() - at) / 60
    return None


def quick(market: dict[str, Any]) -> bool:
    """A bet on where a coin's price is 5 or 15 minutes from now: "btc-updown-5m-1798650000"."""
    return "-updown-" in (market.get("slug") or "")


def report(
    day: date, listed: dict[str, dict[str, Any]], have: set[str], get_json: measure.JsonGetter
) -> list[str]:
    missing = {condition: market for condition, market in listed.items() if condition not in have}
    n = max(1, len(listed))
    lines = [
        f"Markets that closed on {day} (UTC) with $1,000 or more traded, by Polymarket's list: "
        f"{len(listed):,}",
        f"in the store: {len(listed) - len(missing):,} ({100 * (1 - len(missing) / n):.1f}%), "
        f"missing: {len(missing):,}",
        f"of the missing, on where a coin's price is minutes later: {sum(map(quick, missing.values())):,}",
    ]
    some = random.Random(1).sample(sorted(missing), min(LOOK_AT, len(missing)))  # noqa: S311 (a sample)
    left = []
    for condition in some:
        time.sleep(PAUSE_S)
        left.append(minutes_left(missing[condition], trades(condition, get_json)))
    known = sorted(minutes for minutes in left if minutes is not None)
    if known:
        soon = sum(minutes < SOON_MIN for minutes in known)
        lines.append(
            f"{len(known)} of the missing were still open for this many minutes once they had passed $1,000: "
            f"{known[len(known) // 2]:.1f} in the usual case, {known[-1]:.1f} at most, "
            f"under {SOON_MIN} for {soon}"
        )
    return lines


def main(argv: list[str] | None = None, get_json: measure.JsonGetter = measure.http_get_json) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument(
        "--day", type=date.fromisoformat, default=datetime.now(UTC).date() - timedelta(days=1)
    )
    args = parser.parse_args(argv)
    clickhouse = ClickHouseHttp(
        os.environ.get("CLICKHOUSE_URL", "http://127.0.0.1:8123"),
        os.environ.get("CLICKHOUSE_USER", "pmrt"),
        os.environ.get("CLICKHOUSE_PASSWORD", ""),
    )
    print("\n".join(report(args.day, closed_on(args.day, get_json), stored(clickhouse), get_json)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
