"""Which markets of a day the store missed, and how long they were still open."""

from __future__ import annotations

from datetime import date

import pytest

from pmrt import missed

DAY = date(2026, 12, 27)


def market(name, closed, slug="nba-lal-bos-2026-12-27"):
    return {"conditionId": name, "closedTime": closed, "slug": slug}


PAGES = {  # newest first; what's before the day ends the search
    None: ([market("next-day", "2026-12-28 00:00:00+00"), market("last", "2026-12-27 23:59:59.9+00")], "2"),
    "2": (
        [
            market("quick", "2026-12-27T12:07:00Z", "btc-updown-5m-1798372800"),
            market("no-time", None),
            market("first", "2026-12-27 00:00:00+00"),
        ],
        "3",
    ),
    "3": ([market("day-before", "2026-12-26 23:59:59+00")], "4"),
}
NOON = 1_798_372_800  # 2026-12-27 12:00 UTC


def get_json(url, params):
    if url == missed.TRADES_URL:
        assert params["condition"] == "quick"
        if "cursor" not in params:  # newest first, over two pages
            trades = [(NOON + 290, 500), (NOON + 240, 1)]
            return {"data": rows(trades), "pagination": {"has_more": True, "next_cursor": "x"}}
        return {"data": rows([(NOON + 200, 998), (NOON + 10, 1)]), "pagination": {"has_more": False}}
    assert params["closed"] == "true" and params["order"] == "closedTime"
    markets, cursor = PAGES[params.get("after_cursor")]
    return {"markets": markets, "next_cursor": cursor}


def rows(trades):
    return [{"timestamp": at, "size": str(size), "price": "0.5", "proxy_wallet": "0x"} for at, size in trades]


@pytest.fixture(autouse=True)
def _no_waiting(monkeypatch):
    monkeypatch.setattr(missed.measure.time, "sleep", lambda s: None)


def test_a_day_is_from_midnight_to_midnight_utc():
    assert set(missed.closed_on(DAY, get_json)) == {"last", "quick", "first"}


def test_what_is_missing_and_how_long_it_was_still_open():
    listed = missed.closed_on(DAY, get_json)
    lines = missed.report(DAY, listed, {"last", "first", "another"}, get_json)
    assert lines == [
        "Markets that closed on 2026-12-27 (UTC) with $1,000 or more traded, by Polymarket's list: 3",
        "in the store: 2 (66.7%), missing: 1",
        "of the missing, on where a coin's price is minutes later: 1",
        # It passed 1,000 shares 240 seconds after noon, and closed at 12:07
        "1 of the missing were still open for this many minutes once they had passed $1,000: "
        "3.0 in the usual case, 3.0 at most, under 6 for 1",
    ]


def test_nothing_missing_and_nothing_listed():
    assert (
        missed.report(DAY, {"a": market("a", None)}, {"a"}, get_json)[1]
        == "in the store: 1 (100.0%), missing: 0"
    )
    assert len(missed.report(DAY, {}, set(), get_json)) == 3
