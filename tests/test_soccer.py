"""Which soccer markets are listed apart from the rest, and the count of how many are stored."""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime

from pmrt import measure, soccer
from pmrt.sink.clickhouse import schema_statements

NOW = datetime(2026, 12, 28, 17, 40, 12, 345_678, tzinfo=UTC)


def market(n, kind, match="epl-ars-che-2026-12-30", **fields):
    return {
        "id": n,
        "conditionId": f"0x{n}",
        "slug": f"{match}-{kind}-{n}",
        "sportsMarketType": kind,
        "clobTokenIds": json.dumps([f"{n}y", f"{n}n"]),
        **fields,
    }


def test_match_winners_are_always_listed_and_the_four_kinds_around_kickoff():
    winners, four = soccer.listings(NOW)
    assert winners == {"tag_id": 100350, "sports_market_types": "moneyline"}
    assert four == {
        "tag_id": 100350,
        "sports_market_types": ["totals", "spreads", "soccer_team_totals", "first_half_totals"],
        "end_date_min": "2026-12-28T11:40:12Z",  # 6 hours ago
        "end_date_max": "2027-01-05T17:40:12Z",  # in 8 days
    }


def test_several_kinds_travel_in_one_request(monkeypatch):
    """Gamma takes the same parameter more than once."""
    asked = []

    class Answer:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def read(self):
            return b'{"markets": []}'

    def urlopen(request, timeout):
        asked.append(request.full_url)
        return Answer()

    monkeypatch.setattr(measure.urllib.request, "urlopen", urlopen)
    assert list(measure.market_pages(soccer.listings(NOW)[1])) == [[]]
    assert asked == [
        "https://gamma-api.polymarket.com/markets/keyset?limit=100&closed=false&tag_id=100350"
        "&sports_market_types=totals&sports_market_types=spreads&sports_market_types=soccer_team_totals"
        "&sports_market_types=first_half_totals&end_date_min=2026-12-28T11%3A40%3A12Z"
        "&end_date_max=2027-01-05T17%3A40%3A12Z"
    ]


def test_a_match_is_the_slug_up_to_its_date():
    assert soccer.match_of("epl-ars-che-2026-12-30-total-2pt5") == "epl-ars-che-2026-12-30"
    assert soccer.match_of("epl-ars-che-2026-12-30") == "epl-ars-che-2026-12-30"
    assert soccer.match_of("will-it-rain") == "will-it-rain"


def test_what_the_store_has_of_what_polymarket_lists():
    pages = [
        [
            market(1, "totals"),
            market(2, "totals", "epl-liv-mci-2026-12-31"),
            market(3, "soccer_team_totals"),
            market(4, "moneyline"),
        ],
        [market(5, "spreads"), market(6, "totals", clobTokenIds=None), market(7, "totals", conditionId=None)],
    ]
    asked = []

    def get(url, params):
        asked.append(params)
        n = len(asked)
        return {"markets": pages[n - 1], "next_cursor": "more" if n < len(pages) else None}

    found = soccer.listed(NOW, get)
    assert (asked[0]["end_date_min"], asked[0]["end_date_max"]) == (
        "2026-12-28T17:40:12Z",
        "2027-01-03T17:40:12Z",
    )
    assert found == {
        "0x1": ("totals", "epl-ars-che-2026-12-30"),
        "0x2": ("totals", "epl-liv-mci-2026-12-31"),
        "0x3": ("team totals", "epl-ars-che-2026-12-30"),
        "0x4": ("match winners", "epl-ars-che-2026-12-30"),
        "0x5": ("spreads", "epl-ars-che-2026-12-30"),
    }
    lines = [line.split() for line in soccer.table(found, {"0x1", "0x3", "0x4", "0x999"})]
    assert lines[1:] == [
        ["totals", "2", "1", "50.0", "2", "1"],
        ["spreads", "1", "0", "0.0", "1", "0"],
        ["team", "totals", "1", "1", "100.0", "1", "1"],
        ["first-half", "totals", "0", "0", "-", "0", "0"],
        ["the", "four", "together", "4", "2", "50.0", "2", "1"],
        ["match", "winners", "1", "1", "100.0", "1", "1"],
    ]


def test_the_store_is_asked_for_first_outcomes_at_one_quarter_hour():
    class ClickHouse:
        def query(self, sql):
            self.sql = sql
            return "0x1\n0x2\n"

    clickhouse = ClickHouse()
    assert soccer.stored(clickhouse, 1_798_479_000) == {"0x1", "0x2"}
    assert "at = 1798479000000" in clickhouse.sql and "outcome_index = 0" in clickhouse.sql
    assert "'moneyline', 'totals', 'spreads', 'soccer_team_totals', 'first_half_totals'" in clickhouse.sql
    assert soccer.stored(type("Empty", (), {"query": lambda self, sql: ""})(), 0) == set()


def test_the_store_says_whether_it_can_tell_soccer_from_other_sports():
    class ClickHouse:
        def query(self, sql):
            self.sql = sql
            # Basketball's, and a match winner that Polymarket forgot to tag
            return "0x1\ttotals\n0x4\tmoneyline\n0xb\ttotals\n0xc\tmoneyline\n"

    clickhouse = ClickHouse()
    ours = soccer.taken(clickhouse, NOW)
    assert ours == {"0x1": "totals", "0x4": "moneyline", "0xb": "totals", "0xc": "moneyline"}
    assert "end_ts >= 1798479612345 AND end_ts < 1798998012345" in clickhouse.sql
    listed = {
        "0x1": ("totals", "m"),
        "0x2": ("spreads", "m"),
        "0x3": ("totals", "m"),  # not in the store yet
        "0x4": ("match winners", "m"),
        "0x5": ("match winners", "m"),  # the draw
    }
    _, four, winners = soccer.told_apart(listed, {"0x1", "0x2", "0x4", "0x5"}, ours)
    assert re.findall(r"\d+", four) == ["2", "1", "1"]
    assert re.findall(r"\d+", winners) == ["2", "1"]


def test_the_view_has_the_kinds_that_are_listed():
    [view] = [s for s in schema_statements() if s.startswith("CREATE OR REPLACE VIEW pm.soccer_markets")]
    kinds = re.search(r"what IN \(([^)]*)\)", view)[1]
    assert re.findall(r"'(\w+)'", kinds) == list(soccer.KINDS)
    assert f"what = '{soccer.WINNERS}'" in view
