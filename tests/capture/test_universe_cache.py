"""A restarted capture reconnects from the last listing instead of waiting for a new one."""

from __future__ import annotations

import asyncio
import time

from pmrt.capture import universe_cache
from pmrt.capture.service import CaptureService
from pmrt.capture.sinks import MemorySink

from .fakes import FakeMarketChannel
from .test_capture import FAST, run_until, universe


def test_saved_universe_round_trips_and_is_ignored_when_stale_or_for_another_cutoff(tmp_path):
    path = tmp_path / "universe.json"
    listing = universe({"m1": ["a", "b"], "m2": ["c"]})
    assert universe_cache.save(path, listing, 1000.0) > 0
    loaded, saved = universe_cache.load(path, 1000.0, max_age_s=60)
    assert loaded.tokens == ["a", "b", "c"] and loaded.token_market == {"a": "m1", "b": "m1", "c": "m2"}
    assert abs(saved - time.time()) < 5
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
    assert {"assets_ids": ["e", "f"], "operation": "subscribe"} in ops
