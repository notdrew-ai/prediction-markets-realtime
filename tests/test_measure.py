"""Tests for the measurement tool: parsing, aggregation, sharding, and one live loop
against a local fake of the market channel (no network)."""

from __future__ import annotations

import asyncio
import json
import time

import pytest
from websockets.asyncio.server import serve

from pmrt import measure
from pmrt.measure import (
    ConnState,
    Stats,
    Universe,
    assign_shards,
    fetch_universe,
    market_category,
    market_tokens,
    percentiles,
    run_connection,
)

# --- pure helpers ---------------------------------------------------------------------


def test_percentiles_nearest_rank():
    result = percentiles(range(1, 101), (50, 95, 99))
    assert result["p50"] == 50
    assert result["p95"] == 95
    assert result["p99"] == 99
    assert result["min"] == 1
    assert result["max"] == 100
    assert result["mean"] == 50.5
    assert percentiles([]) == {}


def test_assign_shards_deals_round_robin_and_keeps_every_token():
    tokens = [f"t{i}" for i in range(1, 12)]  # busiest first
    shards = assign_shards(tokens, 4)
    assert len(shards) == 3
    assert shards[0] == ["t1", "t4", "t7", "t10"]
    assert max(len(s) for s in shards) <= 4
    assert sorted(t for s in shards for t in s) == sorted(tokens)
    assert assign_shards([], 500) == []
    with pytest.raises(ValueError):
        assign_shards(tokens, 0)


def test_market_tokens_reads_text_encoded_array_and_skips_bookless_markets():
    assert market_tokens({"clobTokenIds": '["111", "222"]'}) == ["111", "222"]
    assert market_tokens({"clobTokenIds": '["111", "222"]', "enableOrderBook": False}) == []
    assert market_tokens({"clobTokenIds": None}) == []
    assert market_tokens({"clobTokenIds": "not json"}) == []


def test_market_category_uses_parent_event_slug():
    assert market_category({"events": [{"slug": "nba-lal-bos-2026-12-17"}], "slug": "x"}) == "nba"
    assert market_category({"slug": "will-it-rain"}) == "will"
    assert market_category({}) == "unknown"


def test_market_info_names_each_token_and_leaves_volume_out():
    market = {
        "conditionId": "0xabc",
        "question": "Will the Lakers win?",
        "slug": "nba-lal-bos-lal",
        "outcomes": '["Lakers", "Celtics"]',
        "events": [{"title": "Lakers vs. Celtics", "slug": "nba-lal-bos-2026-12-17"}],
        "groupItemTitle": "",
        "sportsMarketType": "moneyline",
        "startDate": "2026-12-11T17:00:00Z",
        "endDate": "2026-12-18T03:00:00Z",
        "volumeNum": 12_345,
    }
    assert measure.market_info(market, ["t1", "t2"]) == {
        "condition_id": "0xabc",
        "question": "Will the Lakers win?",
        "slug": "nba-lal-bos-lal",
        "event": "Lakers vs. Celtics",
        "group": None,
        "category": "nba",
        "tokens": ["t1", "t2"],
        "outcomes": ["Lakers", "Celtics"],
        "kind": "moneyline",
        "start": "2026-12-11T17:00:00Z",
        "end": "2026-12-18T03:00:00Z",
    }
    not_a_game = {**market, "sportsMarketType": None}
    assert measure.market_info(not_a_game, ["t1", "t2"])["kind"] is None
    # Names that don't line up with the tokens aren't guessed
    assert measure.market_info({**market, "outcomes": '["Yes"]'}, ["t1", "t2"])["outcomes"] == [None, None]
    assert measure.market_info({**market, "outcomes": "not json"}, ["t1", "t2"])["outcomes"] == [None, None]


def test_fetch_universe_follows_cursor_and_orders_by_volume():
    pages = {
        None: {
            "markets": [
                {
                    "id": 1,
                    "volumeNum": 5_000,
                    "clobTokenIds": '["a1", "a2"]',
                    "slug": "m1",
                    "lastTradePrice": 0.47,
                },
                {"id": 2, "volumeNum": 9_000, "clobTokenIds": '["b1", "b2"]', "slug": "m2"},
                {"id": 3, "volumeNum": 7_000, "clobTokenIds": None, "slug": "m3"},
            ],
            "next_cursor": "c1",
        },
        "c1": {"markets": [{"id": 4, "volume": "8000", "clobTokenIds": '["d1"]', "slug": "m4"}]},
    }
    calls = []

    def fake_get(url, params):
        calls.append(params)
        return pages[params.get("after_cursor")]

    universe = fetch_universe(1000, get_json=fake_get, sleep=lambda s: None)
    assert universe.tokens == ["b1", "b2", "d1", "a1", "a2"]
    assert list(universe.market_info) == ["2", "4", "1"]  # every market used, busiest first
    assert universe.market_info["4"]["tokens"] == ["d1"]
    assert universe.last_price == {"1": 0.47, "2": None, "4": None}  # Gamma leaves it out if never traded
    assert universe.markets_listed == 4
    assert universe.markets_used == 3
    assert universe.markets_without_book == 1
    assert universe.pages == 2
    assert calls[0]["volume_num_min"] == 1000
    assert calls[0]["closed"] == "false"
    assert calls[1]["after_cursor"] == "c1"


def test_fetch_universe_adds_other_listings_whatever_their_volume():
    """Soccer's match winners come from a listing of their own; the ones that have already
    traded enough to be in the main listing aren't taken twice."""
    busy = {"id": 1, "volumeNum": 5_000, "clobTokenIds": '["a1", "a2"]', "slug": "busy"}
    thin = {"id": 2, "volumeNum": 12, "clobTokenIds": '["b1", "b2"]', "slug": "thin"}
    new = {"id": 3, "clobTokenIds": '["c1", "c2"]', "slug": "new"}
    calls = []

    def fake_get(url, params):
        calls.append(params)
        if "tag_id" not in params:
            return {"markets": [busy]}
        if "after_cursor" not in params:
            return {"markets": [busy, new], "next_cursor": "n"}
        return {"markets": [thin]}

    soccer = {"tag_id": 100350, "sports_market_types": "moneyline"}
    universe = fetch_universe(1000, get_json=fake_get, also=(soccer,), sleep=lambda s: None)
    assert universe.tokens == ["a1", "a2", "b1", "b2", "c1", "c2"]  # busiest first
    assert (universe.markets_listed, universe.markets_used, universe.pages) == (3, 3, 3)
    assert calls[1] == {"limit": 100, "closed": "false", **soccer}  # no volume cutoff
    capped = fetch_universe(1000, get_json=fake_get, also=(soccer,), max_markets=5, sleep=lambda s: None)
    assert capped.tokens == ["a1", "a2"]


def test_fetch_universe_refuses_a_repeated_cursor():
    def fake_get(url, params):
        return {"markets": [{"id": 1, "clobTokenIds": '["a"]'}], "next_cursor": "same"}

    with pytest.raises(RuntimeError, match="repeated"):
        fetch_universe(1000, get_json=fake_get, sleep=lambda s: None)


# --- aggregation -----------------------------------------------------------------------


def make_conn(assets=("a1", "a2"), kind="main", subscribed_ago=120.0):
    conn = ConnState(conn_id=0, kind=kind, assets=list(assets))
    conn.subscribed_at = time.time() - subscribed_ago
    return conn


def test_record_counts_events_types_and_activity():
    stats = Stats()
    conn = make_conn()
    now = time.time()
    stamp = str(int(now * 1000) - 250)
    price_change = {
        "event_type": "price_change",
        "market": "0xm",
        "timestamp": stamp,
        "price_changes": [
            {"asset_id": "a1", "price": "0.5", "size": "10", "side": "BUY"},
            {"asset_id": "a2", "price": "0.5", "size": "0", "side": "SELL"},
        ],
    }
    trade = {"event_type": "last_trade_price", "asset_id": "a1", "timestamp": stamp}
    stats.record(conn, json.dumps(price_change), now)
    stats.record(conn, json.dumps([trade, trade]), now)
    stats.record(conn, "PONG", now)
    stats.record(conn, "not json", now)

    assert stats.frames == 2  # PONG and non-JSON are counted apart
    assert stats.events == 3
    assert stats.pongs == 1
    assert stats.non_json == 1
    assert stats.list_frames == 1
    assert stats.events_by_type == {"price_change": 1, "last_trade_price": 2}
    assert stats.asset_events == {"a1": 3, "a2": 1}
    assert stats.changes_per_price_change.values == [2]
    latency = stats.latency_ms["price_change"].values[0]
    assert 200 <= latency <= 300
    assert "price_changes" in stats.keys_by_type["price_change"]
    assert "asset_id" in stats.nested_keys["price_change.price_changes[]"]


def test_books_in_the_first_minute_are_snapshots_not_activity():
    stats = Stats()
    conn = make_conn(subscribed_ago=1.0)
    now = time.time()
    book = {"event_type": "book", "asset_id": "a1", "bids": [{"price": "0.4", "size": "5"}], "asks": []}
    stats.record(conn, json.dumps([book, {**book, "asset_id": "a2"}]), now)
    assert stats.snapshot_books == 2
    assert conn.snapshot_coverage() == 1.0
    assert stats.asset_events == {}
    assert stats.latency_ms == {}

    later = make_conn(subscribed_ago=120.0)
    stats.record(later, json.dumps({**book, "timestamp": str(int(now * 1000))}), now)
    assert stats.asset_events == {"a1": 1}
    assert len(stats.latency_ms["book"].values) == 1


def test_probe_frames_only_track_snapshot_coverage():
    stats = Stats()
    probe = make_conn(assets=("a1", "a2", "a3", "a4"), kind="probe", subscribed_ago=1.0)
    stats.record(probe, json.dumps([{"event_type": "book", "asset_id": "a1"}]), time.time())
    assert probe.snapshot_coverage() == 0.25
    assert stats.frames == 0
    assert stats.events == 0


def test_rates_fill_quiet_seconds_with_zero():
    stats = Stats()
    stats.by_second[100] = [2, 4, 400]
    stats.by_second[102] = [1, 1, 100]
    rates = stats.rates(100, 104)
    assert rates["window_seconds"] == 4
    assert rates["events"] == 5
    assert rates["events_per_s"]["mean"] == 1.25
    assert rates["events_per_s"]["max"] == 4
    assert rates["events_per_s"]["min"] == 0


def test_compression_ratio_on_sampled_frames():
    stats = Stats(compression_every=1)
    conn = make_conn()
    message = json.dumps({"event_type": "last_trade_price", "asset_id": "a1", "timestamp": "1"})
    for _ in range(200):
        stats.record(conn, message, time.time())
    ratio = stats.compression_ratio()
    assert ratio["sample_frames"] == 200
    assert 0 < ratio["zlib6_ratio"] < 0.2  # identical lines compress very well


def test_activity_shares_and_categories():
    stats = Stats()
    stats.asset_events.update({"a1": 8, "b1": 2})
    universe = Universe(
        tokens=["a1", "a2", "b1"],
        token_category={"a1": "nba", "a2": "nba", "b1": "epl"},
        token_market={"a1": "1", "a2": "1", "b1": "2"},
        market_slug={"1": "lakers-win", "2": "arsenal-win"},
    )
    activity = stats.activity(universe)
    assert activity["assets_with_activity"] == 2
    assert activity["share_from_top_1pct_assets"] == 0.8
    assert activity["top_assets"][0] == {"market_slug": "lakers-win", "share": 0.8}
    assert activity["by_category_top15"][0] == {"category": "nba", "share": 0.8}


# --- the connection loop against a local fake of the market channel -------------------


async def fake_market_channel(websocket):
    """Answers like the docs describe: books on subscribe, PONG for PING, then updates."""
    connection_number = fake_market_channel.connections = getattr(fake_market_channel, "connections", 0) + 1
    subscription = json.loads(await websocket.recv())
    assert subscription["type"] == "market"
    books = [
        {"event_type": "book", "asset_id": a, "market": "0xm", "bids": [], "asks": [], "timestamp": "1"}
        for a in subscription["assets_ids"]
    ]
    await websocket.send(json.dumps(books))
    if connection_number == 1:
        await websocket.close(code=1011, reason="test restart")  # forces one reconnect
        return
    async for message in websocket:
        if message == "PING":
            await websocket.send("PONG")
            update = {
                "event_type": "price_change",
                "market": "0xm",
                "timestamp": str(int(time.time() * 1000)),
                "price_changes": [{"asset_id": subscription["assets_ids"][0], "price": "0.5", "size": "1"}],
            }
            await websocket.send(json.dumps(update))


def test_run_connection_reconnects_heartbeats_and_records(monkeypatch):
    fake_market_channel.connections = 0

    async def scenario():
        async with serve(fake_market_channel, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            stats = Stats()
            conn = ConnState(conn_id=1, kind="main", assets=["a1", "a2", "a3"])
            stop = asyncio.Event()
            registry: dict = {}
            task = asyncio.create_task(
                run_connection(
                    conn, stats, stop, url=f"ws://127.0.0.1:{port}", heartbeat_s=0.05, registry=registry
                )
            )
            await asyncio.sleep(2.5)  # covers the 1 s reconnect backoff and several heartbeats
            stop.set()
            await measure.close_all(registry)
            await asyncio.wait_for(task, timeout=5)
            return conn, stats

    conn, stats = asyncio.run(scenario())
    assert conn.connects == 2
    assert conn.closes == {"1011:test restart": 1}
    assert conn.snapshot_coverage() == 1.0
    assert conn.pings_sent >= 3
    assert conn.pongs >= 3
    assert stats.events_by_type["price_change"] >= 3
    assert stats.snapshot_books == 6  # three books per connection, two connections
    assert stats.asset_events["a1"] >= 3


def test_amain_end_to_end_builds_a_json_summary(monkeypatch):
    """The whole run against the local fake: a summary that serializes, with sane numbers."""
    fake_market_channel.connections = 0
    universe = Universe(
        tokens=[f"t{i}" for i in range(6)],
        token_category={f"t{i}": "nba" for i in range(6)},
        token_market={f"t{i}": str(i // 2) for i in range(6)},
        market_slug={"0": "m0", "1": "m1", "2": "m2"},
        markets_listed=3,
        markets_used=3,
    )
    monkeypatch.setattr(measure, "fetch_universe", lambda *a, **k: universe)
    monkeypatch.setattr(measure, "sntp_offset_ms", lambda *a, **k: None)

    async def scenario():
        async with serve(fake_market_channel, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            args = measure.parse_args(
                [
                    "--minutes=0.05",
                    "--shard-size=2",
                    "--probe-sizes=4",
                    "--probe-seconds=1",
                    "--warmup-s=0.5",
                    "--open-interval-s=0.05",
                    f"--ws-url=ws://127.0.0.1:{port}",
                ]
            )
            return await measure.amain(args)

    summary = asyncio.run(scenario())
    json.dumps(summary)  # must serialize
    assert summary["universe"]["tokens"] == 6
    assert summary["connections"]["connections"] == 3
    assert summary["probes"][0]["assets_requested"] == 4
    assert summary["probes"][0]["snapshot_coverage"] == 1.0
    assert summary["steady_state"]["window_seconds"] >= 1
    assert "book" in summary["events_by_type"]
    assert summary["resources"]["max_rss_mb"] > 0
    assert summary["resources"]["cpu_share_of_one_core_while_capturing"] is not None
    assert "per_token" in summary["sequence_numbers"]
    assert isinstance(summary["events_per_minute"], list)
    assert summary["connections"]["negotiated_extensions"] == {"(none)": 3}


# --- additions for the evening run: seq/epoch, lifecycle ids, tiers, wire bytes ---------


def test_seq_tracker_classifies_each_update():
    tracker = measure.SeqTracker()
    tracker.update("a", 1, 10)  # first sighting
    tracker.update("a", 1, 11)  # in order
    tracker.update("a", 1, 11)  # repeat
    tracker.update("a", 1, 15)  # gap: 12, 13, 14 missing
    tracker.update("a", 1, 14)  # backwards: does not move the high-water mark
    tracker.update("a", 1, 16)  # in order again
    tracker.update("a", 2, 1)  # new epoch restarts the count
    tracker.update("a", 2, "x")  # a seq that isn't a number
    summary = tracker.summary()
    assert summary["counts"] == {
        "first_seen": 1,
        "in_order": 2,
        "repeat": 1,
        "gap": 1,
        "backwards": 1,
        "new_epoch": 1,
        "unparsable_seq": 1,
    }
    assert summary["missing_seq_numbers"] == 3
    assert summary["in_order_share"] == 0.4


def test_seq_tracker_snapshots_set_the_baseline():
    tracker = measure.SeqTracker()
    tracker.snapshot("a", 1, 100)
    tracker.update("a", 1, 101)
    tracker.snapshot("a", 1, 105)  # a book that jumped ahead of the updates seen
    tracker.update("a", 1, 106)
    counts = tracker.summary()["counts"]
    assert counts["snapshot_first"] == 1
    assert counts["snapshot_ahead"] == 1
    assert counts["in_order"] == 2


def test_record_tracks_seq_per_token_and_per_market_and_unique_new_markets():
    stats = Stats()
    conn = make_conn()
    now = time.time()
    for seq in (7, 8, 10):
        event = {
            "event_type": "price_change",
            "market": "0xm",
            "timestamp": str(int(now * 1000)),
            "price_changes": [
                {"asset_id": "a1", "price": "0.5", "size": "1", "seq": seq, "epoch": 3},
                {"asset_id": "a2", "price": "0.5", "size": "1", "seq": seq, "epoch": 3},
            ],
        }
        stats.record(conn, json.dumps(event), now)
    new_market = {"event_type": "new_market", "id": "m9", "timestamp": "1"}
    stats.record(conn, json.dumps(new_market), now)
    stats.record(conn, json.dumps(new_market), now)  # broadcast to every connection
    per_token = stats.seq_by_asset.summary()
    assert per_token["counts"] == {"first_seen": 2, "in_order": 2, "gap": 2}
    assert per_token["missing_seq_numbers"] == 2
    assert stats.seq_by_market.summary()["counts"] == {"first_seen": 1, "in_order": 1, "gap": 1}
    assert stats.markets_created == 2
    assert len(stats.new_market_ids) == 1


def test_activity_by_market_volume_tier():
    stats = Stats()
    stats.asset_events.update({"big": 9, "small": 1})
    universe = Universe(
        tokens=["big", "small", "quiet"],
        token_category={},
        token_market={},
        market_slug={},
        token_volume={"big": 2e6, "small": 2_000, "quiet": 50_000},
    )
    tiers = {t["tier"]: t for t in stats.activity(universe)["by_market_volume_tier"]}
    assert tiers[">= $1M"]["share_of_updates"] == 0.9
    assert tiers["$1k-10k"]["share_of_updates"] == 0.1
    assert tiers["$10k-100k"]["tokens"] == 1
    assert tiers["$10k-100k"]["share_of_updates"] == 0.0


def test_rx_bytes_reads_proc_net_dev():
    value = measure.rx_bytes()
    assert value is None or value >= 0


def test_run_connection_records_negotiated_deflate():
    fake_market_channel.connections = 1  # skip the forced restart

    async def scenario():
        async with serve(fake_market_channel, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            conn = ConnState(conn_id=2, kind="main", assets=["a1"])
            stop = asyncio.Event()
            registry: dict = {}
            task = asyncio.create_task(
                run_connection(
                    conn,
                    Stats(),
                    stop,
                    url=f"ws://127.0.0.1:{port}",
                    registry=registry,
                    compression="deflate",
                )
            )
            await asyncio.sleep(0.5)
            stop.set()
            await measure.close_all(registry)
            await asyncio.wait_for(task, timeout=5)
            return conn

    conn = asyncio.run(scenario())
    assert "permessage-deflate" in conn.extensions


def test_seq_tracker_treats_epoch_as_a_label_and_accepts_numeric_strings():
    # The evening run counted every value as unparsable: epoch isn't a number, but it
    # only needs comparing for equality, and seq may arrive as a string.
    tracker = measure.SeqTracker()
    tracker.update("a", "3f9c2a7e-1b2c-4d5e-8f90-123456789abc", "41")
    tracker.update("a", "3f9c2a7e-1b2c-4d5e-8f90-123456789abc", "42")
    tracker.update("a", "0x7a", 43.0)
    tracker.update("a", None, "0x2c")
    summary = tracker.summary()
    assert summary["counts"] == {"first_seen": 1, "in_order": 1, "new_epoch": 2}
    assert summary["value_shapes"] == {
        "epoch": {"str:uuid:36": 2, "str:0xhex:4": 1, "none": 1},
        "seq": {"str:digits:2": 2, "float": 1, "str:0xhex:4": 1},
    }


def test_as_int_and_value_shape_edge_cases():
    assert measure.as_int(True) is None
    assert measure.as_int(7.5) is None
    assert measure.as_int(" 12 ") == 12
    assert measure.as_int("0xff") == 255
    assert measure.as_int("ab12") is None
    assert measure.value_shape("ab12") == "str:hex:4"
    assert measure.value_shape("0.25") == "str:decimal:4"
    assert measure.value_shape("abc-123") == "str:other:7"
    assert measure.value_shape([1]) == "list"


def test_assign_shards_by_market_keeps_each_market_on_one_connection():
    tokens = ["a1", "a2", "b1", "b2", "c1", "c2", "d1", "d2", "e1", "e2"]
    token_market = {t: t[0] for t in tokens}
    shards = measure.assign_shards_by_market(tokens, token_market, shard_size=4)
    assert all(len(shard) <= 4 for shard in shards)
    assert sorted(t for shard in shards for t in shard) == sorted(tokens)
    for shard in shards:
        assert all(t[0] + "1" in shard and t[0] + "2" in shard for t in shard)
    # dealt busiest first, like the token version
    assert shards[0][:2] == ["a1", "a2"]


def test_assign_shards_by_market_adds_a_connection_rather_than_overfill():
    tokens = ["a1", "a2", "b1", "b2", "c1", "c2"]
    token_market = {t: t[0] for t in tokens}
    # ceil(6 / 3) = 2 connections can't hold three 2-token markets at <= 3 each
    shards = measure.assign_shards_by_market(tokens, token_market, shard_size=3)
    assert len(shards) == 3
    assert all(len(shard) == 2 for shard in shards)
