"""Do thin order books explain why soccer's week-ahead prices miss? The calculation of ADR 0035.

The method was written down, and merged, before the first match of the sample was played. Until all of
them have been, this prints how many markets there are in each group, and does the whole calculation
on shuffled results, which should find a difference of about nothing. From ``PLAYED`` on it uses the
real ones.

    python -m pmrt.analysis

The Server workflow's ``analysis`` runs it on the server. Counts and shares only.
"""

from __future__ import annotations

import os
import random
import sys
from collections import defaultdict
from collections.abc import Callable, Iterable
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from operator import itemgetter

import orjson

from pmrt import soccer
from pmrt.normalize.derived import CENT, SCALE
from pmrt.sink.clickhouse import ClickHouseHttp

# The sample: matches that kick off from six days after the four kinds were captured from listing, so
# that a market is in it whatever it had traded by then, to the end of January
FIRST = datetime(2027, 1, 4, tzinfo=UTC)
LAST = datetime(2027, 2, 1, tzinfo=UTC)
PLAYED = datetime(2027, 2, 1, 8, tzinfo=UTC)  # the last ones have closed by then ...
MISSING = 0.01  # ... if no more than this share is still open: a match that was put off

HOURS = (144, 72, 24)  # before kickoff; the first is the one that answers
LOW, HIGH = 40 * CENT, 50 * CENT  # the prices that miss
WIDE = 10 * CENT  # wider than this is thin: where Polymarket stops showing the middle
TRADED = 1_000  # dollars by the close, as in the first project
ENOUGH = 10.0  # points: a difference of this size would explain the miss
RESAMPLES = 10_000
SEED = 35
WINNERS = "match winners"

Miss = tuple[float, float, float]  # points, and the 95% interval around them


@dataclass(frozen=True)
class Book:
    price: int  # in millionths, as in Polymarket's own history
    spread: int
    bids: bool  # someone does

    @property
    def near_even(self) -> bool:
        return LOW <= self.price < HIGH

    @property
    def thin(self) -> bool:
        return self.spread > WIDE


@dataclass(frozen=True)
class Market:
    kind: str
    match: str
    traded: float
    won: bool
    books: dict[int, Book]  # by hours before kickoff
    league: str = ""


def markets(clickhouse: ClickHouseHttp) -> list[Market]:
    """Every market of the sample that has a winner, with its live books: soccer's only, and first
    outcomes only (``pm.soccer_markets``)."""
    text = clickhouse.query(
        "SELECT market, kind, match, category, ifNull(market_volume_usd, 0) AS traded, won, "  # noqa: S608 (constants)
        "hours_before, history_price AS price, full_spread AS spread, bid IS NOT NULL AS bids "
        "FROM pm.resolved_markets WHERE asset_id IN (SELECT asset_id FROM pm.soccer_markets) "
        "AND won IS NOT NULL AND synced "
        f"AND ends >= toDateTime({FIRST.timestamp():.0f}) AND ends < toDateTime({LAST.timestamp():.0f}) "
        f"AND hours_before IN {HOURS} AND history_price IS NOT NULL FORMAT JSONEachRow"
    )
    found: dict[str, Market] = {}
    for line in text.splitlines():
        row = orjson.loads(line)
        kind = soccer.KINDS.get(row["kind"], WINNERS)
        market = found.setdefault(
            row["market"],
            Market(kind, row["match"], float(row["traded"]), bool(row["won"]), {}, row["category"]),
        )
        market.books[row["hours_before"]] = Book(int(row["price"]), int(row["spread"]), bool(row["bids"]))
    return list(found.values())


def undecided(clickhouse: ClickHouseHttp) -> int:
    """The markets of those matches that haven't been resolved yet."""
    return int(
        clickhouse.query(
            "SELECT count() FROM pm.soccer_markets "  # noqa: S608 (constants)
            f"WHERE end_ts >= {FIRST.timestamp() * 1000:.0f} AND end_ts < {LAST.timestamp() * 1000:.0f} "
            "AND market NOT IN (SELECT market FROM pm.lifecycle WHERE kind = 'market_closed')"
        )
    )


def shuffled(sample: list[Market], rng: random.Random) -> list[Market]:
    """The same markets, each with the result of another one."""
    results = [market.won for market in sample]
    rng.shuffle(results)
    return [replace(market, won=won) for market, won in zip(sample, results, strict=True)]


def _by_match(sample: Iterable[Market], hours: int) -> dict[str, tuple[int, float]]:
    """For each match, how many markets, and by how many points they missed together."""
    out: dict[str, tuple[int, float]] = defaultdict(lambda: (0, 0.0))
    for market in sample:
        n, points = out[market.match]
        out[market.match] = n + 1, points + 100 * (market.books[hours].price / SCALE - market.won)
    return out


def _interval(values: list[float]) -> tuple[float, float]:
    values.sort()
    return values[int(0.025 * len(values))], values[int(0.975 * len(values)) - 1]


def resampled(
    matches: list[str], groups: list[dict[str, tuple[int, float]]], of: Callable[[list[float]], float]
) -> tuple[float, float]:
    """The 95% interval of ``of`` the groups' misses, from drawing as many matches as there are, with
    replacement, over and over. Matches and not markets: one has up to 36 of these, and when a match
    ends 0-0 every "over" in it loses."""
    rng = random.Random(SEED)  # noqa: S311 (reproducible, not secret)
    counts = [[group.get(match, (0, 0.0))[0] for match in matches] for group in groups]
    points = [[group.get(match, (0, 0.0))[1] for match in matches] for group in groups]
    values = []
    for _ in range(RESAMPLES):
        drawn = itemgetter(*rng.choices(range(len(matches)), k=len(matches)), 0)  # 0: always a tuple
        totals = [sum(drawn(count)[:-1]) for count in counts]
        if all(totals):
            values.append(of([sum(drawn(p)[:-1]) / n for p, n in zip(points, totals, strict=True)]))
    return _interval(values) if values else (float("nan"), float("nan"))


def miss(sample: list[Market], hours: int) -> Miss | None:
    """The average price minus the share that won, in points."""
    group = _by_match(sample, hours)
    if not group:
        return None
    n, points = (sum(column) for column in zip(*group.values(), strict=True))
    return points / n, *resampled(sorted(group), [group], itemgetter(0))


def difference(thin: list[Market], thick: list[Market], hours: int) -> Miss | None:
    """How much more the thin books missed by, in points."""
    groups = [_by_match(thin, hours), _by_match(thick, hours)]
    if not all(groups):
        return None
    thin_miss, thick_miss = (
        sum(points for _, points in group.values()) / sum(n for n, _ in group.values()) for group in groups
    )
    low, high = resampled(sorted(set(groups[0]) | set(groups[1])), groups, lambda m: m[0] - m[1])
    return thin_miss - thick_miss, low, high


def verdict(found: Miss | None) -> str:
    if found is not None:
        points, low, high = found
        if points >= ENOUGH and low > 0:
            return "Yes, thin books explain it."
        if high < ENOUGH:
            return "No, thin books don't explain it."
    return "Not settled."


def near_even(sample: Iterable[Market], hours: int) -> tuple[list[Market], list[Market]]:
    """The markets priced 40-50% that long before kickoff: with a thin book, and with a thick one."""
    priced = [m for m in sample if hours in m.books and m.books[hours].near_even]
    return [m for m in priced if m.books[hours].thin], [m for m in priced if not m.books[hours].thin]


def _size(sample: list[Market]) -> str:
    return f"{len(sample):,} in {len({market.match for market in sample}):,}"


def counts(sample: list[Market]) -> list[str]:
    """How many markets, and in how many matches, there are in each group. Nothing about who won."""
    line = "{:<20} {:>16} {:>16} {:>16} {:>16}"
    out = []
    for least, name in ((TRADED, f"${TRADED:,} or more traded"), (0, "whatever was traded")):
        columns = ("with a live book", "thin", "nobody bids", "thick")
        out += ["", f"{name}: markets, in how many matches", line.format("", *columns)]
        four = [market for market in sample if market.kind != WINNERS and market.traded >= least]
        groups = [(kind, [m for m in four if m.kind == kind]) for kind in soccer.KINDS.values()]
        groups += [("the four together", four)]
        groups += [(WINNERS, [m for m in sample if m.kind == WINNERS and m.traded >= least])]
        for name, group in groups:
            thin, thick = near_even(group, HOURS[0])
            empty = [m for m in thin if not m.books[HOURS[0]].bids]
            there = [m for m in group if HOURS[0] in m.books]
            out.append(line.format(name, *map(_size, (there, thin, empty, thick))))
    leagues: dict[str, set[str]] = defaultdict(set)
    for market in sample:
        leagues[market.league].add(market.match)
    most = sorted(leagues.items(), key=lambda pair: (-len(pair[1]), pair[0]))
    listed = ", ".join(f"{league} {len(matches):,}" for league, matches in most)
    return [*out, "", f"The leagues they're from, and how many matches: {listed or 'none yet'}"]


def _row(name: str, group: list[Market], hours: int) -> str:
    line = "{:<34} {:>8} {:>8} {:>8} {:>8}   {}"
    found = miss(group, hours)
    if found is None:
        return line.format(name, 0, 0, "-", "-", "-")
    price = 100 * sum(m.books[hours].price for m in group) / SCALE / len(group)
    won = 100 * sum(m.won for m in group) / len(group)
    points = f"{found[0]:.1f} [{found[1]:.1f}, {found[2]:.1f}]"
    matches = len({market.match for market in group})
    return line.format(name, len(group), matches, f"{price:.1f}%", f"{won:.1f}%", points)


def _minus(found: Miss | None) -> str:
    if found is None:
        return "thin minus thick: one of the two groups has no market"
    return f"thin minus thick: {found[0]:.1f} points [{found[1]:.1f}, {found[2]:.1f}]"


def answer(sample: list[Market]) -> list[str]:
    """Everything ADR 0035 asks for, on the results there are."""
    head = "{:<34} {:>8} {:>8} {:>8} {:>8}   {}".format(
        "", "markets", "matches", "price", "won", "missed by, in points [95% interval]"
    )
    first = HOURS[0]
    out = []
    for least, name in ((TRADED, f"${TRADED:,} or more traded"), (0, "whatever was traded, as a second cut")):
        four = [market for market in sample if market.kind != WINNERS and market.traded >= least]
        thin, thick = near_even(four, first)
        out += ["", f"== {name}: priced 40-50% six days before kickoff", head]
        out += [_row("thin books", thin, first), _row("thick books", thick, first)]
        found = difference(thin, thick, first)
        out.append(_minus(found))
        if least:
            out.append(f"THE ANSWER: {verdict(found)}")
        out += ["", _row("thin, and nobody bids", [m for m in thin if not m.books[first].bids], first)]
        out += [_row("thin, and someone bids", [m for m in thin if m.books[first].bids], first)]
        for kind in soccer.KINDS.values():
            for what, group in (("thin", thin), ("thick", thick)):
                out.append(_row(f"{kind}, {what}", [m for m in group if m.kind == kind], first))
        winners = [market for market in sample if market.kind == WINNERS and market.traded >= least]
        for what, group in zip(("thin", "thick"), near_even(winners, first), strict=True):
            out.append(_row(f"{WINNERS}, {what}", group, first))
        out += ["", "the same, closer to kickoff"]
        for hours in HOURS[1:]:
            groups = near_even(four, hours)
            for what, group in zip(("thin", "thick"), groups, strict=True):
                out.append(_row(f"{hours} hours before, {what}", group, hours))
            out.append(_minus(difference(*groups, hours)))
        out += ["", "the markets with a thin book six days before, and what became of them"]
        for hours in HOURS:
            still = [market for market in thin if hours in market.books]
            out.append(_row(f"{hours} hours before", still, hours))
            wide = sum(market.books[hours].thin for market in still)
            out[-1] += f", {wide:,} of them still thin" if hours != first else ""
    return out


def main(now: datetime | None = None) -> int:
    clickhouse = ClickHouseHttp(
        os.environ.get("CLICKHOUSE_URL", "http://127.0.0.1:8123"),
        os.environ.get("CLICKHOUSE_USER", "pmrt"),
        os.environ.get("CLICKHOUSE_PASSWORD", ""),
    )
    sample, waiting = markets(clickhouse), undecided(clickhouse)
    print(f"Soccer matches that kick off from {FIRST:%Y-%m-%d} up to {LAST:%Y-%m-%d} (UTC), and what their")
    print(f"books were like {HOURS[0]} hours before. Markets without a result yet: {waiting:,}")
    print("\n".join(counts(sample)))
    played = (now or datetime.now(UTC)) >= PLAYED
    if played and waiting <= MISSING * (len(sample) + waiting):
        print("\n".join(answer(sample)))
        return 0
    # Shuffled, so there's nothing in it about thin and thick books. The groups' own misses aren't
    # printed: together they'd still say how many won in all
    mixed = shuffled(sample, random.Random(SEED))  # noqa: S311 (reproducible, not secret)
    four = [market for market in mixed if market.kind != WINNERS and market.traded >= TRADED]
    found = difference(*near_even(four, HOURS[0]), HOURS[0])
    why = f"{MISSING:.0%} or fewer are waiting for a result" if played else f"{PLAYED:%Y-%m-%d %H:%M} UTC"
    print(f"\nThe results stay closed until {why} (ADR 0035). The same calculation on shuffled ones:")
    print(_minus(found))
    print(f"If those were the results, the answer would be: {verdict(found)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
