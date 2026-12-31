"""Checkpoints: a restored processor carries on exactly as one that never stopped."""

from __future__ import annotations

import gzip
from types import SimpleNamespace

import orjson
import pytest

from pmrt.capture.frames import CONTROL, DATA
from pmrt.normalize import checkpoint, derived
from pmrt.normalize.processor import STATE_VERSION, Processor

from .test_books import change
from .test_derived import message, snap

S = 1_000
Q = derived.QUARTERS_AN_HOUR * derived.QUARTER_MS  # a quarter-hour that is also on the hour


def records():
    """Two tokens over a quarter-hour boundary on the hour, a reconnect and a trade."""
    trade = orjson.dumps(
        {
            "event_type": "last_trade_price",
            "market": "m",
            "asset_id": "a",
            "price": "0.41",
            "size": "3",
            "side": "SELL",
            "timestamp": str(Q - 20 * S),
        }
    )
    return [
        ("c0", CONTROL, orjson.dumps({"event": "connected"}), (Q - 120 * S) * 1_000_000),
        ("c0", CONTROL, orjson.dumps({"event": "subscribed"}), (Q - 119 * S) * 1_000_000),
        ("c0", DATA, snap("a", Q - 118 * S), (Q - 118 * S) * 1_000_000),
        ("c0", DATA, snap("b", Q - 118 * S), (Q - 118 * S) * 1_000_000),
        (
            "c0",
            DATA,
            message(Q - 90 * S, change("a", 11, "BUY", "0.41", "7", "0.41", "0.42")),
            (Q - 90 * S) * 10**6,
        ),
        ("c0", DATA, trade, (Q - 20 * S) * 1_000_000),
        (
            "c0",
            DATA,
            message(Q - 10 * S, change("b", 11, "SELL", "0.42", "5", "0.4", "0.42")),
            (Q - 10 * S) * 10**6,
        ),
        # -- a checkpoint lands somewhere in here --
        ("c0", CONTROL, orjson.dumps({"event": "closed", "reason": "1006"}), (Q + 5 * S) * 1_000_000),
        ("c0", CONTROL, orjson.dumps({"event": "connected"}), (Q + 7 * S) * 1_000_000),
        ("c0", CONTROL, orjson.dumps({"event": "subscribed"}), (Q + 8 * S) * 1_000_000),
        ("c0", DATA, snap("a", Q + 8 * S, seq=12), (Q + 8 * S) * 1_000_000),
        (
            "c0",
            DATA,
            message(Q + 30 * S, change("a", 13, "BUY", "0.40", "0", "0.39", "0.42")),
            (Q + 30 * S) * 10**6,
        ),
        (
            "c0",
            DATA,
            message(Q + 95 * S, change("b", 12, "BUY", "0.40", "9", "0.40", "0.42")),
            (Q + 95 * S) * 10**6,
        ),
    ]


def run(proc: Processor, recs) -> None:
    for n, (conn, kind, payload, recv_ns) in enumerate(recs):
        proc.record(conn, kind, payload, recv_ns, f"s:{n}")


@pytest.mark.parametrize("cut", range(1, 12))
def test_a_restored_processor_derives_exactly_what_an_unbroken_one_does(cut):
    full: list = []
    whole = Processor(lambda kind, row: full.append((kind, row)))
    run(whole, records())
    whole.finish()

    before: list = []
    first = Processor(lambda kind, row: before.append((kind, row)))
    run(first, records()[:cut])  # then it stops without warning: no finish()
    saved = orjson.loads(checkpoint.encode("pm.raw.v1", 0, first.state()))["state"]  # as on disk

    after: list = []
    second = Processor(lambda kind, row: after.append((kind, row)))
    second.restore(saved)
    for n, rec in enumerate(records()[cut:], start=cut):
        conn, kind, payload, recv_ns = rec
        second.record(conn, kind, payload, recv_ns, f"s:{n}")
    second.finish()

    assert before + after == full


def test_the_file_round_trips_and_refuses_another_topic(tmp_path):
    path = tmp_path / "normalizer.ckpt.json.gz"
    p = Processor()
    run(p, records()[:5])
    size = checkpoint.save(path, "pm.raw.v1", 5, p.state())
    assert size == path.stat().st_size and not path.with_name(path.name + ".tmp").exists()
    saved = checkpoint.load(path, "pm.raw.v1")
    assert saved["offset"] == 5 and saved["state"]["version"] == STATE_VERSION
    assert checkpoint.load(path, "pm.raw.v2") is None
    assert checkpoint.load(tmp_path / "missing.gz", "pm.raw.v1") is None
    path.write_bytes(gzip.compress(b"{not json"))
    assert checkpoint.load(path, "pm.raw.v1") is None


def test_the_hours_trades_and_the_last_trade_survive_a_restart():
    pairs = [{"id": "1", "tokens": ["a", "b"], "last_trade_price": 0.4}, {"id": "2", "tokens": ["y", "x"]}]
    p = Processor()
    p.record("listing", CONTROL, orjson.dumps({"event": "markets", "markets": pairs}), (Q - 120 * S) * 10**6)
    run(p, records()[:6])  # up to the trade in a, 20 s before the hour
    rows: list = []
    restored = Processor(lambda kind, row: rows.append((kind, row)))
    restored.restore(orjson.loads(checkpoint.encode("pm.raw.v1", 6, p.state()))["state"])
    assert (
        restored.listed
        == p.listed
        == {
            "a": ("b", 400_000),
            "b": ("a", 600_000),
            "x": ("y", None),
            "y": ("x", None),
        }
    )
    run(restored, records()[6:])
    a, b = sorted((r for k, r in rows if k == "liquidity_1h"), key=lambda r: r["asset_id"])
    assert (a["at"], a["last_trade"], a["last_trade_ts"]) == (Q, 410_000, Q - 20 * S)
    assert (a["trades"], a["volume"], a["volume_usd"]) == (1, 3.0, 1.23)
    assert (b["last_trade"], b["last_trade_ts"], b["trades"]) == (590_000, Q - 20 * S, 0)


def test_a_state_without_trades_restores_and_an_older_normalizer_can_read_this_one():
    """The deploy that added the hour's trades, and the rollback from it."""
    p = Processor()
    run(p, records()[:6])
    state = orjson.loads(checkpoint.encode("pm.raw.v1", 6, p.state()))["state"]
    trades = state.pop("trades")  # asset, last trade and its time, trades, shares, dollars
    assert [row[:2] + row[3:] for row in trades] == [["a", 410_000, 1, 3.0, 1.23]]
    assert state.pop("listed") == []
    before = Processor()
    before.restore(state)
    assert before.tracks["a"].last_trade is None and before.tracks["a"].trades == 0
    assert before.tracks["a"].quarter == p.tracks["a"].quarter  # so its next hourly row is due when it was
    assert state["version"] == 2 and all(len(track) == 5 for track in state["tracks"])  # as it was


def test_a_version_1_state_with_levels_as_lists_still_restores():
    p = Processor()
    run(p, records()[:5])
    v2 = orjson.loads(checkpoint.encode("pm.raw.v1", 5, p.state()))["state"]
    v1 = {
        **v2,
        "version": 1,
        "books": [[a, e, s, list(bids.items()), list(asks.items())] for a, e, s, bids, asks in v2["books"]],
    }
    old, new = Processor(), Processor()
    old.restore(v1)
    new.restore(v2)
    assert {a: (b.bids, b.asks, b.best_bid, b.best_ask) for a, b in old.books.items()} == {
        a: (b.bids, b.asks, b.best_bid, b.best_ask) for a, b in new.books.items()
    }
    assert old.books and all(type(k) is int for b in old.books.values() for k in b.bids)


class Partition:
    def __init__(self, partition: int) -> None:
        self.partition, self.offset = partition, -1


class ResumingConsumer:
    def __init__(self, low: int, high: int) -> None:
        self.low, self.high = low, high
        self.assigned: list[Partition] = []

    def subscribe(self, topics, on_assign=None) -> None:
        on_assign(self, [Partition(0)])

    def assign(self, partitions) -> None:
        self.assigned = partitions

    def get_watermark_offsets(self, tp, timeout=None):
        return self.low, self.high

    def consume(self, num_messages, timeout):
        return []

    def commit(self, offsets=None, asynchronous=True) -> None:
        pass


class NullProducer:
    def __init__(self) -> None:
        self.answers: list = []

    def produce(self, topic, on_delivery, **kwargs) -> None:
        self.answers.append(on_delivery)

    def flush(self, timeout=0) -> int:
        while self.answers:
            self.answers.pop()(None, SimpleNamespace(offset=lambda: 0))
        return 0


def test_the_service_resumes_at_the_checkpoint_when_it_is_still_retained(tmp_path):
    from pmrt.normalize.service import Normalizer

    path = tmp_path / "ckpt.json.gz"
    p = Processor()
    run(p, records()[:7])
    checkpoint.save(path, "pm.raw.v1", 7, p.state())

    consumer = ResumingConsumer(low=0, high=40)
    normalizer = Normalizer(consumer, NullProducer(), checkpoint_path=path)
    normalizer.run(lambda: True)
    assert consumer.assigned[0].offset == 7 and normalizer.resumed_from == 7
    assert set(normalizer.processor.books) == {"a", "b"}

    consumer = ResumingConsumer(low=10, high=40)  # retention has since removed offset 7
    normalizer = Normalizer(consumer, NullProducer(), checkpoint_path=path)
    normalizer.run(lambda: True)
    assert normalizer.resumed_from is None and normalizer.processor.books == {}
