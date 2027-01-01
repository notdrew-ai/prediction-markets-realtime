"""The store's price against Polymarket's own history: what counts as the same, and what's counted."""

from __future__ import annotations

import json
import re

import pytest

from pmrt import prices

MARK = 1_798_632_000  # 2026-12-30 12:00 UTC
ROWS = [  # kind, first outcome, best bid and ask in millionths
    ("totals", "same", 400_000, 450_000),
    ("totals", "nobody-bids", None, 970_000),
    ("spreads", "moved", 300_000, 500_000),
    ("spreads", "old", 480_000, 520_000),
    ("spreads", "older-still", 480_000, 520_000),
    ("soccer_team_totals", "never-seen", 300_000, 500_000),
    ("soccer_team_totals", "looked-at-late", 300_000, 500_000),
    ("moneyline", "a-cent-off", 480_000, 500_000),
    ("moneyline", "one-odd-look", 480_000, 500_000),
    ("moneyline", "just-left-it", 480_000, 500_000),
    ("first_half_totals", "empty", None, None),
    ("first_half_totals", "store-out-of-date", 300_000, 500_000),
]
CHANGES = {  # the store's: from how many seconds after the hour a book had which price
    "moved": [(-9_000, 400_000), (12, 550_000), (31, 570_000)],
    "old": [(-90_000, 600_000), (-3_000, 500_000), (-70, 510_000), (700, 520_000)],
    "older-still": [(-90_000, 500_000), (-20_000, 530_000), (-300, 500_000)],
    "looked-at-late": [(-9_000, 400_000), (4_000, 550_000)],
    "one-odd-look": [(-90_000, 490_000), (580, 700_000)],
    "just-left-it": [(-7_000, 620_000), (-4, 490_000)],
    "store-out-of-date": [(-48_744, 400_000)],
}


def bucket(price, at=MARK, seconds=43_200):
    return {"timestamp": at, "price": price, "resolution_seconds": seconds}


HISTORY = {
    "same": [bucket(0.9, MARK - 43_200), bucket(0.425), bucket(0.6, MARK + 43_200), bucket(0.7, MARK, 0)],
    "nobody-bids": [bucket(0.485)],
    "moved": [bucket(0.55)],  # between the hour and the look
    "old": [bucket(0.6)],  # the book left that price 50 minutes before
    "older-still": [bucket(0.6)],  # and this one never had it, in 12 hours
    "never-seen": [bucket(0.4, MARK - 43_200)],
    "looked-at-late": [bucket(0.55)],
    "a-cent-off": [bucket(0.5)],
    "one-odd-look": [bucket(0.7)],
    "just-left-it": [bucket(0.62)],  # the price from before the hour
    "empty": [bucket(0.485)],
    "store-out-of-date": [bucket(0.6)],
}


def looks(*prices_from):
    """Polymarket's looks, one a minute for 24 hours, from which minute on they had which price."""
    found = []
    for n, (since, price) in enumerate(prices_from):
        until = prices_from[n + 1][0] if n + 1 < len(prices_from) else 720
        found += [bucket(price, MARK + 60 * minute, 60) for minute in range(since, until)]
    return found


LOOKS = {
    "moved": looks((-720, 0.4), (0, 0.55), (1, 0.57)),
    "old": looks((-720, 0.6)),
    "older-still": looks((-720, 0.6)),
    "looked-at-late": looks((75, 0.55)),
    "one-odd-look": looks((-720, 0.49), (0, 0.7), (1, 0.49)),
    "just-left-it": looks((-720, 0.62), (1, 0.49)),
    "store-out-of-date": [*looks((-720, 0.4), (-300, 0.6)), bucket(0.61, MARK + 30, 0)],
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
        if "maxOrNullIf" in sql:
            return json.dumps({"since": 812.4, "until": None})
        had = CHANGES[re.search(r"asset_id = '([\w-]+)'", sql)[1]]
        at = int(re.search(r"ts - (\d+)", sql)[1]) // 1000 - MARK
        since, until = (
            int(ms) // 1000 - MARK for ms in re.search(r"ts >= (\d+) AND ts < (\d+)", sql).groups()
        )
        around = [change for change in had if since <= change[0] < until]
        before = [change for change in had if change[0] < since][-1:]
        return "\n".join(
            json.dumps({"seconds": seconds - at, "bid": price, "ask": price})
            for seconds, price in before + around
        )


def test_a_side_without_anyone_counts_as_nothing_or_a_dollar():
    assert prices.middle(400_000, 450_000) == 425_000
    assert prices.middle(None, 970_000) == 485_000
    assert prices.middle(20_000, None) == 510_000


def test_each_kind_says_how_many_agree_and_why_the_others_dont(monkeypatch, capsys):
    clickhouse = ClickHouse()
    monkeypatch.setattr(prices, "ClickHouseHttp", lambda *args: clickhouse)
    asked = []

    def look(token, at_s):
        asked.append((token, at_s))
        return LOOKS[token]

    assert prices.main(["--at", "2026-12-30T12:00Z"], ask=HISTORY.get, look=look) == 0
    lines = capsys.readouterr().out.splitlines()
    assert "2026-12-30 12:00 UTC" in lines[0] and "12 first outcomes" in lines[1]
    assert [line.split() for line in lines[3:9]] == [
        # compared, nobody bids, within a cent, %, a moment away, one odd look, an old price, other, no price
        ["totals", "2", "1", "2", "100.0", "0", "0", "0", "0", "0"],
        ["spreads", "3", "0", "0", "0.0", "1", "0", "2", "0", "0"],
        ["team", "totals", "1", "0", "0", "0.0", "1", "0", "0", "0", "1"],
        ["first-half", "totals", "1", "0", "0", "0.0", "0", "0", "0", "1", "1"],
        ["match", "winners", "3", "0", "1", "33.3", "1", "1", "0", "0", "0"],
        ["all", "of", "them", "10", "1", "3", "30.0", "3", "1", "2", "1", "2"],
    ]
    # moved and looked-at-late had it at the look. just-left-it: 4 s before the hour, so 24 before the look
    assert "0.0 s from Polymarket's look in the usual case, 24.0" in lines[9]
    # The book left it 3,000 s before the hour, or more than 12 hours before
    assert "the book had left it 385 minutes before in the usual case," in lines[11]
    assert lines[12].startswith("720 at most")
    assert lines[13] == "1 of them got their first look later, up to 75 minutes"
    # The store's book hadn't changed for 812 minutes and never did again. Polymarket's price had, 300 ago
    assert lines[16].split() == ["first-half", "totals", "812", "-", "300", "0", "of", "16"]
    assert len(lines) == 17
    assert sorted(asked) == sorted((token, MARK) for token in LOOKS)  # nobody else's minutes are asked for
    assert f"at = {MARK * 1000})" in clickhouse.asked[0] and "LIMIT 250 BY kind" in clickhouse.asked[0]


def test_a_price_that_polymarket_came_back_to_isnt_an_old_one():
    """The book left it 50 minutes before, but Polymarket's price has changed since then."""
    had = [(-90_000, 600_000), (-3_000, 500_000)]
    assert prices.age(600_000, had, since=-3_060) == 3_020
    assert prices.age(600_000, had, since=-2_940) is None
    assert prices.age(600_000, had, since=-60) is None


def test_without_polymarkets_looks_there_is_no_reason():
    """Its API didn't answer, or the market is younger than the 12 hours before."""
    for points in (None, [], looks((-100, 0.6))):
        why = prices.explain(ClickHouse(), "older-still", 600_000, points, MARK)
        assert why.reason == "other"
    assert (why.seconds, why.beside) == (6_000, "0 of 16")


def test_a_book_that_never_moved_says_nothing_about_who_is_right():
    still = [(-90_000, 500_000), (-9_000, 505_000)]
    assert prices.age(600_000, still, since=-43_200) is None
    assert prices.age(600_000, [], since=-43_200) is None


def test_nothing_from_that_time_is_said_and_no_one_is_asked(monkeypatch, capsys):
    monkeypatch.setattr(prices, "ClickHouseHttp", lambda *a: type("Empty", (), {"query": lambda s, q: ""})())
    assert prices.main([], ask=pytest.fail, look=pytest.fail) == 0
    assert capsys.readouterr().out.count("0 first outcomes") == 3


def test_the_last_three_times_are_compared_and_each_token_is_asked_for_once(monkeypatch, capsys):
    clickhouse, asked = ClickHouse(), []
    monkeypatch.setattr(prices, "ClickHouseHttp", lambda *args: clickhouse)
    monkeypatch.setattr(prices.time, "time", lambda: MARK + 50_000)

    def ask(asset):
        asked.append(asset)
        return [bucket(0.425, MARK - n * 43_200) for n in range(4)] if asset == "same" else []

    assert prices.main([], ask=ask, look=pytest.fail) == 0
    out = capsys.readouterr().out
    assert re.findall(r"from (\S+ \S+) UTC", out) == [
        "2026-12-29 12:00",
        "2026-12-30 00:00",
        "2026-12-30 12:00",
    ]
    assert out.count("all of them") == 3
    assert sorted(asked) == sorted({name for _, name, _, _ in ROWS})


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
