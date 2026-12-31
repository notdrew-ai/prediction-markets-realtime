"""The store's price against Polymarket's own history: what counts as the same, and what's counted."""

from __future__ import annotations

import json

import pytest

from pmrt import prices

MARK = 1_798_632_000  # 2026-12-30 12:00 UTC
ROWS = [  # kind, first outcome, best bid and ask in millionths
    ("totals", "same", 400_000, 450_000),
    ("totals", "nobody-bids", None, 970_000),
    ("spreads", "moved", 300_000, 500_000),
    ("soccer_team_totals", "never-seen", 300_000, 500_000),
    ("moneyline", "a-cent-off", 480_000, 500_000),
    ("moneyline", "far-off", 480_000, 500_000),
    ("moneyline", "just-left-it", 480_000, 500_000),
    ("first_half_totals", "empty", None, None),
]


def bucket(price, at=MARK, seconds=43_200):
    return {"timestamp": at, "price": price, "resolution_seconds": seconds}


HISTORY = {
    "same": [bucket(0.9, MARK - 43_200), bucket(0.425), bucket(0.6, MARK + 43_200), bucket(0.7, MARK, 0)],
    "nobody-bids": [bucket(0.485)],
    "moved": [bucket(0.55)],  # between the hour and the look
    "never-seen": [bucket(0.4, MARK - 43_200)],
    "a-cent-off": [bucket(0.5)],
    "far-off": [bucket(0.7)],
    "just-left-it": [bucket(0.62)],  # the price from before the hour
    "empty": [bucket(0.485)],
}


class ClickHouse:
    def __init__(self):
        self.asked = []

    def query(self, sql):
        self.asked.append(sql)
        if "pm.liquidity_1h" in sql:
            return "\n".join(
                json.dumps(
                    {
                        "kind": kind,
                        "asset": asset,
                        "bid": bid,
                        "ask": ask,
                        "price": None if bid is ask is None else prices.middle(bid, ask),
                    }
                )
                for kind, asset, bid, ask in ROWS
            )
        return "\n".join(
            json.dumps({"asset": asset, "seconds": seconds, "bid": bid, "ask": ask})
            for asset, seconds, bid, ask in (
                ("moved", -900, 300_000, 500_000),
                ("moved", 12, 540_000, 560_000),
                ("moved", 31, 550_000, 590_000),
                ("far-off", -800, 480_000, 500_000),
                ("far-off", 500, 690_000, 710_000),  # long after
                ("just-left-it", -700, 610_000, 630_000),
                ("just-left-it", -4, 480_000, 500_000),
            )
        )


def test_a_side_without_anyone_counts_as_nothing_or_a_dollar():
    assert prices.middle(400_000, 450_000) == 425_000
    assert prices.middle(None, 970_000) == 485_000
    assert prices.middle(20_000, None) == 510_000


def test_each_kind_says_how_many_agree_and_why_the_others_dont(monkeypatch, capsys):
    clickhouse = ClickHouse()
    monkeypatch.setattr(prices, "ClickHouseHttp", lambda *args: clickhouse)
    assert prices.main(["--at", "2026-12-30T12:00Z"], ask=HISTORY.get) == 0
    lines = capsys.readouterr().out.splitlines()
    assert "2026-12-30 12:00 UTC" in lines[0] and "8 first outcomes" in lines[1]
    assert [line.split() for line in lines[3:-2]] == [
        # compared, nobody bids, within a cent, %, a moment away, other, no price
        ["totals", "2", "1", "2", "100.0", "0", "0", "0"],
        ["spreads", "1", "0", "0", "0.0", "1", "0", "0"],
        ["team", "totals", "0", "0", "0", "-", "0", "0", "1"],
        ["first-half", "totals", "0", "0", "0", "-", "0", "0", "1"],
        ["match", "winners", "3", "0", "1", "33.3", "1", "1", "0"],
        ["all", "of", "them", "6", "1", "3", "50.0", "2", "1", "2"],
    ]
    # moved: at the look. just-left-it: 4 seconds before the hour, so 24 before the look. far-off: 480 after
    assert lines[-2].endswith("the book had that price 24.0 s from Polymarket's look in the")
    assert lines[-1].startswith("usual case, 480.0 at most.")
    books, changes = clickhouse.asked
    assert f"at = {MARK * 1000})" in books and "LIMIT 250 BY kind" in books
    assert "'moved', 'far-off', 'just-left-it'" in changes  # only what differs is looked up


def test_nothing_from_that_time_is_said_and_no_one_is_asked(monkeypatch, capsys):
    monkeypatch.setattr(prices, "ClickHouseHttp", lambda *a: type("Empty", (), {"query": lambda s, q: ""})())
    assert prices.main([], ask=pytest.fail) == 0
    assert "0 first outcomes" in capsys.readouterr().out


def test_it_goes_back_to_the_newest_time_that_polymarket_has():
    """The points of 12 hours come long after they're over."""
    half_a_day = 43_200
    clickhouse = ClickHouse()
    assert (
        prices.newest_mark(clickhouse, MARK + 20 * 3_600, HISTORY.get) == MARK + half_a_day
    )  # "same" has one
    assert prices.newest_mark(clickhouse, MARK + 3 * half_a_day + 5, HISTORY.get) == MARK + half_a_day
    assert "LIMIT 4 BY kind" in clickhouse.asked[0]
    # Not for good: if there's none in three days, something else is wrong, and the table says so
    assert prices.newest_mark(clickhouse, MARK, lambda token: []) == MARK - 5 * half_a_day


def test_only_the_times_polymarket_has_points_for():
    with pytest.raises(SystemExit):
        prices.main(["--at", "2026-12-30T13:00Z"])
