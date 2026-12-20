"""Capture's listing becomes one row per outcome token, with its market's names."""

from __future__ import annotations

import orjson

from pmrt.capture.frames import CONTROL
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
