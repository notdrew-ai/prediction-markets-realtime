"""Polymarket's own lag: its timestamp on a price change to capture receiving it."""

from __future__ import annotations

from pmrt.capture.frames import DATA
from pmrt.normalize.processor import LATE_MS, Processor

from .test_books import change
from .test_derived import message, snap

MS = 1_000_000  # ns


def test_late_price_changes_are_counted_by_connection():
    p = Processor(lambda kind, row: None)
    p.record("c0", DATA, snap("a", 1_000), 1_000 * MS)
    p.record("c0", DATA, message(2_000, change("a", 11, "BUY", "0.41", "7", "0.41", "0.42")), 2_050 * MS)
    late = message(3_000, change("a", 12, "BUY", "0.41", "8", "0.41", "0.42"))
    p.record("c0", DATA, late, (3_000 + LATE_MS + 1) * MS)
    assert p.source_lag.total == 2 and p.late_by_conn == {"c0": 1}
    summary = p.summary()["late_price_changes"]
    assert summary["late"] == 1 and summary["of"] == 2 and summary["top"] == {"c0": [1, 2, 1.0]}
