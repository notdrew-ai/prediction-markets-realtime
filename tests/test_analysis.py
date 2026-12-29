"""The calculation that answers the question: what's in which group, and nothing about who won too early."""

from __future__ import annotations

import json
import random
import re
from datetime import timedelta

import pytest

from pmrt import analysis
from pmrt.analysis import PLAYED, RESAMPLES, WINNERS, Book, Market


def market(price=0.45, spread=0.5, bids=True, won=False, match="m"):
    book = Book(round(price * 1e6), round(spread * 1e6), bids)
    return Market("totals", match, 5_000.0, won, dict.fromkeys((144, 72, 24), book))


def test_the_groups_are_cut_where_the_method_says():
    thin, thick = analysis.near_even(
        [
            market(0.40, 0.50),  # from 40 cents ...
            market(0.499999, 0.100001),  # ... up to 50, and thin over 10 cents
            market(0.45, 0.10),  # thick at 10
            market(0.399999, 0.50),
            market(0.50, 0.02),
        ],
        144,
    )
    assert [m.books[144].spread for m in thin] == [500_000, 100_001]
    assert [m.books[144].spread for m in thick] == [100_000]
    assert analysis.near_even([Market("totals", "m", 1.0, True, {})], 144) == ([], [])


def test_the_miss_is_the_average_price_minus_the_share_that_won():
    sample = [market(0.48, won=n < 2, match=f"m{n}") for n in range(10)]
    points, low, high = analysis.miss(sample, 144)
    assert points == pytest.approx(28)
    assert low < 28 < high <= 48.0001  # at most: none of them won
    assert analysis.miss(sample, 144) == (points, low, high)  # the same every time
    assert analysis.miss([], 144) is None


def test_a_match_counts_once_however_many_markets_it_has(monkeypatch):
    """Ten markets of one match that all go the same way say as little as one."""
    monkeypatch.setattr(analysis, "RESAMPLES", 2_000)
    alone = [market(0.45, won=n % 2 == 0, match=f"m{n}") for n in range(40)]
    together = [market(0.45, won=n % 2 == 0, match=f"m{n}") for n in range(40) for _ in range(10)]
    assert analysis.miss(together, 144) == pytest.approx(analysis.miss(alone, 144))
    apart = [market(0.45, won=n % 2 == 0, match=f"m{n}") for n in range(400)]
    wide, narrow = (found[2] - found[1] for found in (analysis.miss(s, 144) for s in (together, apart)))
    assert wide > 2.5 * narrow


def test_the_difference_and_what_it_means():
    thin = [market(0.46, won=n % 5 == 0, match=f"m{n % 90}") for n in range(400)]  # won 20%
    thick = [market(0.46, 0.05, won=n % 20 < 9, match=f"m{n % 90}") for n in range(200)]  # won 45%
    points, low, high = analysis.difference(thin, thick, 144)
    assert points == pytest.approx(25) and 10 < low < 25 < high
    assert analysis.verdict((points, low, high)) == "Yes, thin books explain it."
    assert analysis.difference(thin, [], 144) is None
    for found, meaning in (
        ((10.0, 0.1, 30.0), "Yes"),
        ((9.9, 0.1, 30.0), "Not settled"),
        ((12.0, -0.1, 24.0), "Not settled"),
        ((2.0, -5.0, 9.9), "No,"),
        ((-20.0, -30.0, -12.0), "No,"),
        ((2.0, -5.0, 10.0), "Not settled"),
        (None, "Not settled"),
    ):
        assert analysis.verdict(found).startswith(meaning), found


def test_shuffled_results_find_nothing():
    thin = [market(match=f"m{n % 300}") for n in range(2_700)]
    thick = [market(spread=0.05, won=n % 2 == 0, match=f"m{n}") for n in range(300)]
    assert analysis.difference(thin, thick, 144)[0] == pytest.approx(50)
    mixed = analysis.shuffled(thin + thick, random.Random(2))  # noqa: S311 (a test)
    assert sum(m.won for m in mixed) == 150
    assert [m.books for m in mixed] == [m.books for m in thin + thick]
    points, low, high = analysis.difference(*analysis.near_even(mixed, 144), 144)
    assert abs(points) < 5 and high - low < 10


class ClickHouse:
    """100 matches with a thin and a thick market each: the thin ones never win."""

    waiting = 0

    def __init__(self, *args):
        pass

    def query(self, sql):
        if sql.startswith("SELECT count()"):
            return f"{self.waiting}\n"
        rows = []
        for n in range(100):
            for kind, spread, won in (("totals", 900_000, False), ("spreads", 40_000, n % 2 == 0)):
                for hours in (144, 72, 24):
                    rows.append(
                        {
                            "market": f"{kind}-{n}",
                            "kind": kind,
                            "match": f"m{n}",
                            "category": "epl" if n < 60 else "lal",
                            "traded": 2_000,
                            "won": won,
                            "hours_before": hours,
                            "price": 450_000,
                            "spread": spread,
                            "bids": spread < 900_000,
                        }
                    )
        return "\n".join(map(json.dumps, rows))


def printed(capsys, monkeypatch, now, waiting=0):
    monkeypatch.setattr(ClickHouse, "waiting", waiting)
    monkeypatch.setattr(analysis, "ClickHouseHttp", ClickHouse)
    assert analysis.main(now) == 0
    return capsys.readouterr().out


def test_nothing_about_the_results_is_printed_before_every_match_is_played(capsys, monkeypatch):
    for now, waiting in ((PLAYED - timedelta(seconds=1), 0), (PLAYED, 3)):  # 3 of 203 are still open
        out = printed(capsys, monkeypatch, now, waiting)
        assert "stay closed" in out and "THE ANSWER" not in out and "won" not in out
        assert re.search(r"the four together +200 in 100 +100 in 100 +100 in 100 +100 in 100\n", out)
        assert "how many matches: epl 60, lal 40\n" in out
        points = float(re.search(r"thin minus thick: (-?[\d.]+) points", out)[1])
        assert abs(points) < 20  # it's 50 on the real ones


def test_then_the_real_ones_answer_the_question(capsys, monkeypatch):
    out = printed(capsys, monkeypatch, PLAYED, waiting=2)
    assert "THE ANSWER: Yes, thin books explain it." in out and "stay closed" not in out
    assert re.search(r"thin books +100 +100 +45\.0% +0\.0% +45\.0 \[45\.0, 45\.0\]", out)
    assert re.search(r"thin minus thick: 50\.0 points", out)
    assert f"{WINNERS}, thin" in out and "24 hours before, thick" in out
    assert out.count("thin minus thick: 50.0 points") == 6  # at each of the three times, in both cuts
    assert RESAMPLES == 10_000
