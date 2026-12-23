"""Lanes: which markets each lane gets, and the names each lane's pieces use."""

from __future__ import annotations

import asyncio
import zlib

import pytest

from pmrt import lanes, measure
from pmrt.capture.__main__ import parse_args as capture_args
from pmrt.capture.service import CaptureService
from pmrt.capture.sinks import MemorySink
from pmrt.normalize.__main__ import main as normalize_main
from pmrt.sink.report import merge_normalizers

from .capture.fakes import FakeMarketChannel
from .capture.test_capture import FAST, run_until, universe


def listing(n_markets: int) -> measure.Universe:
    """``n_markets`` markets of two tokens each, with names and volumes, busiest first."""
    markets = {f"0x{i:064x}": [f"t{i}a", f"t{i}b"] for i in range(n_markets)}
    out = universe(markets)
    out.token_volume = {t: float(n_markets - i) for i, t in enumerate(out.tokens)}
    out.token_category = dict.fromkeys(out.tokens, "Sports")
    out.market_slug = {m: f"slug-{m[-4:]}" for m in markets}
    out.market_info = {m: {"question": f"Q {m[-4:]}"} for m in markets}
    out.last_price = dict.fromkeys(markets, 0.4)
    out.markets_listed = out.markets_used = n_markets
    return out


def test_one_lane_keeps_every_name_as_it_was():
    assert lanes.raw_topic(1, 0) == "pm.raw.v1"
    assert lanes.normalizer_group(1, 0) == "pmrt-normalizer"
    assert lanes.connection_prefix(1, 0) == "c"
    whole = listing(5)
    assert lanes.keep(whole, 1, 0) is whole


def test_two_lanes_get_their_own_topics_groups_and_connection_names():
    assert [lanes.raw_topic(2, i) for i in (0, 1)] == ["pm.raw.v1.lane0", "pm.raw.v1.lane1"]
    assert [lanes.normalizer_group(2, i) for i in (0, 1)] == [
        "pmrt-normalizer-lane0",
        "pmrt-normalizer-lane1",
    ]
    assert [lanes.connection_prefix(2, i) for i in (0, 1)] == ["l0c", "l1c"]


@pytest.mark.parametrize(("count", "lane"), [(0, 0), (2, 2), (2, -1)])
def test_a_lane_that_doesnt_exist_is_refused(count, lane):
    with pytest.raises(ValueError, match="lane"):
        lanes.raw_topic(count, lane)


def test_a_markets_lane_is_stable_and_the_split_is_even():
    market = "0x" + "ab" * 32
    assert lanes.lane_of(market, 2) == zlib.crc32(market.encode()) % 2  # the same in every process
    counts = [0, 0]
    for i in range(10_000):
        counts[lanes.lane_of(f"0x{i:064x}", 2)] += 1
    assert abs(counts[0] - counts[1]) < 500  # within 5% of an even split


def test_the_lanes_split_a_listing_into_disjoint_halves_with_each_market_whole():
    whole = listing(200)
    halves = [lanes.keep(whole, 2, lane) for lane in (0, 1)]
    assert sorted(halves[0].tokens + halves[1].tokens) == sorted(whole.tokens)
    assert not set(halves[0].tokens) & set(halves[1].tokens)
    for lane, half in enumerate(halves):
        markets = {half.token_market[t] for t in half.tokens}
        assert all(lanes.lane_of(m, 2) == lane for m in markets)
        for m in markets:  # both of a market's tokens, never one
            assert {f"t{int(m, 16)}a", f"t{int(m, 16)}b"} <= set(half.tokens)
        assert half.tokens == [t for t in whole.tokens if t in set(half.tokens)]  # still busiest first
        assert set(half.market_info) == set(half.market_slug) == set(half.last_price) == markets
        assert set(half.token_volume) == set(half.token_category) == set(half.tokens)
        assert half.markets_used == len(markets)
        assert half.markets_listed == whole.markets_listed  # what the listing saw


def test_capture_picks_its_lanes_topic_unless_one_is_given(monkeypatch):
    monkeypatch.delenv("RAW_TOPIC", raising=False)
    monkeypatch.delenv("LANES", raising=False)
    monkeypatch.delenv("LANE", raising=False)
    assert capture_args([]).topic == "pm.raw.v1"
    assert capture_args(["--lanes", "2", "--lane", "1"]).topic == "pm.raw.v1.lane1"
    monkeypatch.setenv("LANES", "2")
    monkeypatch.setenv("LANE", "0")
    assert capture_args([]).topic == "pm.raw.v1.lane0"
    assert capture_args(["--topic", "other"]).topic == "other"
    with pytest.raises(SystemExit):
        capture_args(["--lane", "2"])


def test_the_normalizer_refuses_a_lane_that_doesnt_exist(monkeypatch):
    monkeypatch.setenv("LANES", "2")
    monkeypatch.setenv("LANE", "2")
    with pytest.raises(SystemExit):
        normalize_main([])


def test_a_lanes_connections_carry_its_prefix():
    async def scenario():
        async with FakeMarketChannel(updates=1) as server:
            service = CaptureService(
                MemorySink(),
                lambda: universe({"m1": ["a", "b"], "m2": ["c", "d"]}),
                max_tokens=2,
                stagger_s=0.0,
                url=server.url,
                connection_kwargs=FAST,
                name_prefix=lanes.connection_prefix(2, 1),
            )
            stop = asyncio.Event()
            await run_until(service, stop, lambda: len(service.connections) == 2, timeout=10)
            return service

    service = asyncio.run(scenario())
    assert [c.name for c in service.connections] == ["l1c000", "l1c001"]


def test_the_pipeline_report_adds_up_each_lanes_published_rows():
    one = {"published": 10, "records": 99}
    assert merge_normalizers([one]) is one
    assert merge_normalizers([{"published": 10}, {"published": 5}]) == {"published": 15, "lanes": 2}
