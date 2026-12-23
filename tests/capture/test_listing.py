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


def universe(markets, prices=None):
    return measure.Universe(
        tokens=[],
        token_category={},
        token_market={},
        market_slug={},
        market_info=markets,
        last_price=prices or {},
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
    assert written(sink)[0]["markets"][0] == {"id": "0", **info(0), "last_trade_price": None}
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


def test_the_last_price_goes_along_but_a_new_one_writes_nothing():
    sink = MemorySink()
    listing = ListingRecorder(sink)
    assert listing.record(universe({"1": info(1)}, {"1": 0.47})) == 1
    assert written(sink)[-1]["markets"][0]["last_trade_price"] == 0.47
    assert listing.record(universe({"1": info(1)}, {"1": 0.52})) == 0  # it changes on every listing


def test_a_market_that_comes_back_is_written_again():
    """The normalizer forgets a market when its tokens are unsubscribed."""
    sink = MemorySink()
    listing = ListingRecorder(sink)
    listing.record(universe({"1": info(1), "2": info(2)}))
    assert listing.record(universe({"1": info(1)})) == 0
    assert listing.record(universe({"1": info(1), "2": info(2)})) == 1
    assert [m["id"] for m in written(sink)[-1]["markets"]] == ["2"]


def test_a_listing_without_names_writes_nothing():
    sink = MemorySink()
    assert ListingRecorder(sink).record(universe({})) == 0
    assert sink.records == []
