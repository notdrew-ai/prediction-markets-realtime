"""Capture's listing becomes one row per outcome token, with its market's names, and one row
per market that closed, with what each outcome paid."""

from __future__ import annotations

import orjson

from pmrt.capture.frames import CONTROL, DATA
from pmrt.normalize import derived
from pmrt.normalize.processor import Processor

MARKET = {
    "id": "9",
    "condition_id": "0xm",
    "question": "Will the Lakers win?",
    "slug": "nba-lal-bos-lal",
    "event": "Lakers vs. Celtics",
    "group": None,
    "category": "nba",
    "tokens": ["t1", "t2"],
    "outcomes": ["Lakers", "Celtics"],
    "kind": "moneyline",
    "start": "2026-12-11T17:00:00.5Z",
    "end": "2026-12-18T03:00:00Z",
}


def rows_from(markets, recv_ns=1_766_000_000_123_000_000):
    rows: list = []
    p = Processor(lambda kind, row: rows.append((kind, row)))
    p.record("listing", CONTROL, orjson.dumps({"event": "markets", "markets": markets}), recv_ns)
    return p, rows


def test_each_token_gets_a_row_with_its_outcome_and_market():
    _, rows = rows_from([MARKET])
    assert [kind for kind, _ in rows] == ["outcome", "outcome"]
    first = rows[0][1]
    assert first == {
        "id": derived.event_id("outcome", "t1"),
        "asset_id": "t1",
        "market": "0xm",
        "market_id": "9",
        "outcome": "Lakers",
        "outcome_index": 0,
        "question": "Will the Lakers win?",
        "event": "Lakers vs. Celtics",
        "group_title": None,
        "slug": "nba-lal-bos-lal",
        "category": "nba",
        "kind": "moneyline",
        "start_ts": 1_797_008_400_500,
        "end_ts": 1_797_562_800_000,
        "listed_ts": 1_766_000_000_123,  # when capture wrote the record
    }
    assert rows[1][1]["outcome"] == "Celtics" and rows[1][1]["outcome_index"] == 1


def test_a_later_listing_of_a_token_has_the_same_id():
    _, first = rows_from([MARKET])
    _, later = rows_from([{**MARKET, "question": "Renamed?"}], recv_ns=1_766_000_300_000_000_000)
    assert first[0][1]["id"] == later[0][1]["id"]  # so the newer row replaces the older
    assert later[0][1]["listed_ts"] > first[0][1]["listed_ts"]


def test_names_that_do_not_line_up_are_left_empty_and_bad_entries_counted():
    p, rows = rows_from([{**MARKET, "outcomes": ["Lakers"]}, "not a market", {"id": "x"}])
    assert [r["outcome"] for _, r in rows] == [None, None]
    assert p.counts["bad_market_records"] == 2


def test_iso_times():
    assert derived.iso_ms("2026-12-18T03:00:00Z") == 1_797_562_800_000
    assert derived.iso_ms("2026-12-18T03:00:00.250Z") == 1_797_562_800_250
    assert derived.iso_ms("2026-12-18") == 1_797_552_000_000  # midnight UTC
    assert derived.iso_ms("soon") is None
    assert derived.iso_ms(None) is None


CLOSED = {
    "id": "9",
    "condition_id": "0xm",
    "tokens": ["t1", "t2"],
    "outcomes": ["Lakers", "Celtics"],
    "paid": ["0", "1"],
    "closed": "2026-12-18 05:31:07.25+00",
    "volume": 1234.567,
}


def closed_rows(*markets):
    rows: list = []
    p = Processor(lambda kind, row: rows.append((kind, row)))
    p.record("listing", CONTROL, orjson.dumps({"event": "results", "markets": markets}), 1)
    return p, rows


def test_a_closed_market_gets_a_row_with_what_each_outcome_paid():
    _, rows = closed_rows(CLOSED)
    assert rows == [
        (
            "lifecycle",
            {
                "id": derived.event_id("lifecycle", "market_closed", "0xm"),
                "kind": "market_closed",
                "market": "0xm",
                "ts": 1_797_571_867_250,
                "assets_ids": ["t1", "t2"],
                "outcomes": ["Lakers", "Celtics"],
                "winning_asset_id": "t2",
                "winning_outcome": "Celtics",
                "payouts": [0, 1_000_000],
                "volume_usd": 1234.567,
            },
        )
    ]


def test_records_from_before_the_kind_and_the_volume_still_make_rows():
    """A raw topic keeps six hours, so right after an update some records are from before it."""
    _, rows = rows_from([{k: v for k, v in MARKET.items() if k not in ("kind", "start")}])
    assert (rows[0][1]["kind"], rows[0][1]["start_ts"]) == (None, None)
    _, [(_, row)] = closed_rows({k: v for k, v in CLOSED.items() if k != "volume"})
    assert row["volume_usd"] is None and row["payouts"] == [0, 1_000_000]


def test_a_match_that_was_called_off_has_no_winner():
    _, [(_, row)] = closed_rows({**CLOSED, "paid": ["0.69", "0.31"]})
    assert row["payouts"] == [690_000, 310_000]
    assert row["winning_asset_id"] is None and row["winning_outcome"] is None


def test_the_result_is_a_row_of_its_own_next_to_the_announcement():
    rows: list = []
    p = Processor(lambda kind, row: rows.append(row))
    event = {"event_type": "market_resolved", "id": "9", "market": "0xm", "winning_asset_id": "t2"}
    p.record("c0", DATA, orjson.dumps(event), 1)
    for _ in range(2):  # written again after a restart
        p.record("listing", CONTROL, orjson.dumps({"event": "results", "markets": [CLOSED]}), 2)
    assert [row["kind"] for row in rows] == ["market_resolved", "market_closed", "market_closed"]
    assert rows[0]["id"] != rows[1]["id"] and rows[1] == rows[2]


def test_results_that_do_not_line_up_are_counted_and_skipped():
    p, rows = closed_rows(
        "not a market",
        {**CLOSED, "paid": ["1"]},
        {**CLOSED, "paid": ["1", None]},
        {**CLOSED, "tokens": [], "outcomes": [], "paid": []},
        {**CLOSED, "condition_id": None},
    )
    assert rows == [] and p.counts["bad_market_records"] == 5
