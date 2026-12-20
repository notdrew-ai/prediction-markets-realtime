"""Capture writes market names to the raw topic: new or changed markets only, in batches."""

from __future__ import annotations

import orjson

from pmrt import measure
from pmrt.capture.frames import CONTROL
from pmrt.capture.listing import BATCH, LISTING, ListingRecorder
from pmrt.capture.sinks import MemorySink


def info(n, question=None):
    return {
        "condition_id": f"0x{n}",
        "question": question or f"Will {n} happen?",
        "slug": f"will-{n}",
        "event": None,
        "group": None,
        "category": "will",
        "tokens": [f"{n}y", f"{n}n"],
        "outcomes": ["Yes", "No"],
        "end": None,
    }


def universe(markets):
    return measure.Universe(
        tokens=[], token_category={}, token_market={}, market_slug={}, market_info=markets
    )


def written(sink):
    return [orjson.loads(r.payload) for r in sink.records]


def test_the_first_listing_writes_every_market_in_batches_on_its_own_session():
    sink = MemorySink()
    listing = ListingRecorder(sink)
    markets = {str(n): info(n) for n in range(BATCH * 2 + 50)}
    assert listing.record(universe(markets)) == len(markets)

    records = sink.records
    assert [len(p["markets"]) for p in written(sink)] == [BATCH, BATCH, 50]
    assert {r.kind for r in records} == {CONTROL} and {r.conn for r in records} == {LISTING}
    assert [r.seq for r in records] == [1, 2, 3]
    assert written(sink)[0]["markets"][0] == {"id": "0", **info(0)}
    assert listing.summary()["last_seq"] == 3


def test_later_listings_write_only_new_or_changed_markets():
    sink = MemorySink()
    listing = ListingRecorder(sink)
    listing.record(universe({"1": info(1), "2": info(2)}))
    assert listing.record(universe({"1": info(1), "2": info(2)})) == 0
    assert len(sink.records) == 1

    assert listing.record(universe({"1": info(1), "2": info(2, "Renamed?"), "3": info(3)})) == 2
    assert [m["id"] for m in written(sink)[-1]["markets"]] == ["2", "3"]
    assert listing.markets_written == 4


def test_a_listing_without_names_writes_nothing():
    sink = MemorySink()
    assert ListingRecorder(sink).record(universe({})) == 0
    assert sink.records == []
