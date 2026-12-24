"""Every derived row the processor can produce matches its topic's JSON Schema in contracts/."""

from __future__ import annotations

import json
from pathlib import Path

import orjson
import pytest
from jsonschema import Draft202012Validator

from pmrt.capture.frames import CONTROL, DATA
from pmrt.normalize import derived
from pmrt.normalize.processor import Processor

from .test_books import change, snapshot

CONTRACTS = Path(__file__).resolve().parents[2] / "contracts"
S = 1_000


def validators():
    out = {}
    for path in sorted(CONTRACTS.glob("*.json")):
        schema = json.loads(path.read_text())
        Draft202012Validator.check_schema(schema)
        out[path.stem] = Draft202012Validator(schema)
    return out


def every_kind_of_row():
    rows = []
    p = Processor(lambda kind, row: rows.append((kind, row)))
    m = derived.QUARTERS_AN_HOUR * derived.QUARTER_MS  # on the hour, so there are hourly rows too

    def msg(ts, *changes):
        body = {
            "event_type": "price_change",
            "market": "m",
            "timestamp": str(ts),
            "price_changes": list(changes),
        }
        return orjson.dumps(body)

    p.record("c0", DATA, orjson.dumps([{**snapshot("a"), "timestamp": str(m - 70 * S)}]))
    p.record("c0", DATA, orjson.dumps([{**snapshot("b", asks=()), "timestamp": str(m - 70 * S)}]))
    p.record("c0", DATA, msg(m - 60 * S, change("a", 11, "BUY", "0.41", "7", "0.41", "0.42")))
    p.record(
        "c0", DATA, msg(m - 50 * S, change("a", 14, "SELL", "0.42", "0", "0.41", "1"))
    )  # a gap, ask empties
    p.record(
        "c0", DATA, msg(m + 10 * S, change("a", 15, "BUY", "0.30", "1", "0.41", "1"))
    )  # minute and quarter
    p.record("c0", DATA, msg(m + 20 * S, change("b", 11, "BUY", "0.20", "2", "0.40", "1")))
    p.record(
        "c0",
        DATA,
        orjson.dumps(
            [
                {
                    "event_type": "last_trade_price",
                    "asset_id": "a",
                    "market": "m",
                    "price": "0.41",
                    "size": "12.5",
                    "side": "SELL",
                    "fee_rate_bps": "0",
                    "timestamp": str(m + 21 * S),
                    "transaction_hash": "0xabc",
                },
                {
                    "event_type": "new_market",
                    "id": "123",
                    "market": "0xm",
                    "slug": "will-x",
                    "question": "Will X?",
                    "assets_ids": ["a", "b"],
                    "outcomes": ["Yes", "No"],
                    "timestamp": str(m + 22 * S),
                },
                {
                    "event_type": "market_resolved",
                    "market": "0xm",
                    "winning_asset_id": "a",
                    "winning_outcome": "Yes",
                },
                {
                    "event_type": "tick_size_change",
                    "asset_id": "a",
                    "market": "m",
                    "old_tick_size": "0.01",
                    "new_tick_size": "0.001",
                    "timestamp": str(m + 23 * S),
                },
            ]
        ),
        1_000_000_000,
    )
    p.record("c0", CONTROL, orjson.dumps({"event": "closed", "reason": "1001 server shutting down"}), 1)
    p.record("c0", CONTROL, orjson.dumps({"event": "subscribed"}), 2_000_000_001)
    market = {
        "id": "9",
        "condition_id": "0xm",
        "question": "Will X?",
        "slug": "will-x",
        "event": "X",
        "group": None,
        "category": "will",
        "tokens": ["a", "b"],
        "outcomes": ["Yes", "No"],
        "end": "2026-12-31T12:00:00Z",
    }
    p.record("listing", CONTROL, orjson.dumps({"event": "markets", "markets": [market]}), 2_000_000_002)
    closed = {**market, "paid": ["0.69", "0.31"], "closed": "2026-12-31 14:00:00.5+00"}
    p.record("listing", CONTROL, orjson.dumps({"event": "results", "markets": [closed]}), 2_000_000_003)
    p.finish()
    return rows


@pytest.fixture(scope="module")
def rows():
    return every_kind_of_row()


def test_every_kind_is_produced(rows):
    assert {kind for kind, _ in rows} == set(derived.TOPICS)
    events = {row["kind"] for kind, row in rows if kind == "lifecycle"}
    assert events == {"new_market", "market_resolved", "market_closed", "tick_size_change"}


def test_every_row_matches_its_contract(rows):
    checks = validators()
    assert set(checks) == set(derived.TOPICS.values())
    for kind, row in rows:
        errors = list(checks[derived.TOPICS[kind]].iter_errors(row))
        assert not errors, (kind, row, [e.message for e in errors])


def test_contracts_reject_drift():
    checks = validators()
    row = next(r for k, r in every_kind_of_row() if k == "tob")
    assert not list(checks["pm.tob.v1"].iter_errors(row))
    assert list(checks["pm.tob.v1"].iter_errors(row | {"surprise": 1}))  # unknown field
    assert list(checks["pm.tob.v1"].iter_errors(row | {"bid": 1_500_000}))  # a price above 1
