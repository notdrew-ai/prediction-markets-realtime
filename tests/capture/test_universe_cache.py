"""A restarted capture reconnects from the last listing instead of waiting for a new one."""

from __future__ import annotations

import asyncio
import time

import orjson

from pmrt.capture import universe_cache
from pmrt.capture.service import CaptureService
from pmrt.capture.sinks import MemorySink

from .fakes import FakeMarketChannel
from .test_capture import FAST, run_until, universe


def test_saved_universe_round_trips_and_is_ignored_when_stale_or_for_another_cutoff(tmp_path):
    path = tmp_path / "universe.json"
    listing = universe({"m1": ["a", "b"], "m2": ["c"]})
    assert universe_cache.save(path, listing, 1000.0) > 0
    loaded, saved, plan = universe_cache.load(path, 1000.0, max_age_s=60)
    assert loaded.tokens == ["a", "b", "c"] and loaded.token_market == {"a": "m1", "b": "m1", "c": "m2"}
    assert abs(saved - time.time()) < 5
    assert plan is None  # saved without one, as files from before plans were
    assert universe_cache.load(path, 500.0, max_age_s=60) is None  # another volume cutoff
    assert universe_cache.load(path, 1000.0, max_age_s=60, now=lambda: time.time() + 120) is None  # stale
    assert universe_cache.load(tmp_path / "missing.json", 1000.0, max_age_s=60) is None
    path.write_bytes(b"{not json")
    assert universe_cache.load(path, 1000.0, max_age_s=60) is None
    assert not list(tmp_path.glob("*.tmp"))


def test_service_reconnects_from_the_saved_listing_then_lists_again_at_once():
    saved = universe({"m1": ["a", "b"], "m2": ["c", "d"]})
    fresh = universe({"m2": ["c", "d"], "m3": ["e", "f"]})
    fetched_at: list[float] = []

    def fetch():  # a real listing takes about a minute; long enough here to connect first
        fetched_at.append(time.monotonic())
        time.sleep(0.5)
        return fresh

    async def scenario():
        sink = MemorySink()
        async with FakeMarketChannel(updates=1) as server:
            service = CaptureService(
                sink,
                fetch,
                max_tokens=8,
                refresh_s=60.0,  # the first listing mustn't wait for this
                stagger_s=0.0,
                url=server.url,
                connection_kwargs=FAST,
                cached=saved,
            )
            stop = asyncio.Event()
            await run_until(service, stop, lambda: service.refreshes >= 1, timeout=10)
            return server, service

    server, service = asyncio.run(scenario())
    assert service.started_from_cache
    first = server.messages(lambda m: m.get("type") == "market")[0]["assets_ids"]
    assert first == ["a", "b", "c", "d"]  # subscribed from the saved listing
    assert len(fetched_at) == 1  # the new listing came after, not before
    ops = server.messages(lambda m: "operation" in m)
    assert {"assets_ids": ["a", "b"], "operation": "unsubscribe"} in ops
    assert {"assets_ids": ["e", "f"], "operation": "subscribe", "custom_feature_enabled": True} in ops


def test_the_plan_round_trips_and_is_ignored_when_it_does_not_match_the_listing(tmp_path):
    path = tmp_path / "universe.json"
    listing = universe({"m1": ["a", "b"], "m2": ["c"]})
    universe_cache.save(path, listing, 1000.0, [["c"], ["a", "b"]])
    assert universe_cache.load(path, 1000.0, max_age_s=60).plan == [["c"], ["a", "b"]]
    universe_cache.save(path, listing, 1000.0, [["c"], ["a"]])  # "b" missing
    saved = universe_cache.load(path, 1000.0, max_age_s=60)
    assert saved.plan is None and saved.universe.tokens == ["a", "b", "c"]  # the listing still serves


def run_resumed(saved_plan, max_tokens=8):
    """A service restarted from {m1: a b, m2: c d}, then listing {m2: c d, m3: e f}."""
    saved = universe({"m1": ["a", "b"], "m2": ["c", "d"]})
    fresh = universe({"m2": ["c", "d"], "m3": ["e", "f"]})
    planned: list = []

    def fetch():
        time.sleep(0.5)
        return fresh

    async def scenario():
        async with FakeMarketChannel(updates=1) as server:
            service = CaptureService(
                MemorySink(),
                fetch,
                max_tokens=max_tokens,
                refresh_s=60.0,
                stagger_s=0.0,
                url=server.url,
                connection_kwargs=FAST,
                cached=saved,
                cached_plan=saved_plan,
                on_planned=lambda listing, plan: planned.append((listing, plan)),
            )
            stop = asyncio.Event()
            await run_until(service, stop, lambda: service.refreshes >= 1, timeout=10)
            return server, service

    server, service = asyncio.run(scenario())
    return server, service, planned, fresh


def test_a_restart_resumes_the_saved_plan_so_no_token_moves():
    # Dealt again, all four tokens would share one connection (max 8).
    server, service, planned, fresh = run_resumed([["c", "d"], ["a", "b"]])
    assert service.resumed_plan
    subscribed = [m["assets_ids"] for m in server.messages(lambda m: m.get("type") == "market")]
    assert subscribed[:2] == [["c", "d"], ["a", "b"]]
    # The listing after it unsubscribes m1 from c001, and m3 goes where there's most room.
    assert [c.name for c in service.connections] == ["c000", "c001"]
    assert planned == [(fresh, [["c", "d"], ["e", "f"]])]  # saved with the plan it made


def test_a_saved_plan_that_no_longer_fits_is_dealt_again():
    _, service, _, _ = run_resumed([["a", "b", "c", "d"]], max_tokens=3)
    assert not service.resumed_plan
    assert all(len(c.tokens) <= 3 for c in service.connections)


def test_a_saved_listing_is_only_used_by_the_lane_it_was_saved_for(tmp_path):
    path = tmp_path / "universe.json"
    listing = universe({"m1": ["a", "b"]})
    universe_cache.save(path, listing, 1000.0, lanes=2, lane=1)
    assert universe_cache.load(path, 1000.0, max_age_s=60, lanes=2, lane=1) is not None
    assert universe_cache.load(path, 1000.0, max_age_s=60, lanes=2, lane=0) is None  # another lane
    assert universe_cache.load(path, 1000.0, max_age_s=60) is None  # saved with two lanes, read with one


def test_a_listing_saved_before_lanes_counts_as_lane_0_of_1(tmp_path):
    path = tmp_path / "universe.json"
    path.write_bytes(
        orjson.dumps(
            {
                "version": universe_cache.FILE_VERSION,
                "saved_unix": time.time(),
                "volume_min": 1000.0,
                "tokens": ["a"],
                "token_market": {"a": "m1"},
            }
        )
    )
    assert universe_cache.load(path, 1000.0, max_age_s=60) is not None
    assert universe_cache.load(path, 1000.0, max_age_s=60, lanes=2, lane=0) is None
