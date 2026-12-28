"""What each lane received, minute by minute: the rows completeness is judged by."""

from __future__ import annotations

import orjson

from pmrt.capture.frames import CONTROL, DATA
from pmrt.normalize.processor import Processor

from .test_books import change, snapshot
from .test_derived import collect, message, of

S = 1_000_000_000  # one second in ns
T = 30_000_000 * 60 * S  # the start of a minute


def frame(p: Processor, at: int, conn: str = "l1c000", payload: bytes | None = None) -> None:
    p.record(conn, DATA, payload or message(at // 1_000_000, change("a", 1, "BUY", "0.4", "1", "", "")), at)


def rows_of(rows: list) -> list[tuple]:
    return [
        ((r["minute"] * 1_000_000 - T) // (60 * S), r["frames"], r["books"], r["books_unsynced"])
        for r in of(rows, "coverage_1m")
    ]


def test_a_row_for_every_minute_with_frames_and_none_for_a_silent_one():
    rows, emit = collect()
    p = Processor(emit, lane=1)
    frame(p, T + 1 * S, payload=orjson.dumps([snapshot("a"), snapshot("b")]))
    frame(p, T + 59 * S)
    frame(p, T + 60 * S)  # the first of the next minute closes this one
    assert rows_of(rows) == [(0, 2, 2, 0)]
    p.record("l1c000", CONTROL, orjson.dumps({"event": "closed", "reason": "1006"}), T + 61 * S)
    # Nothing in minutes 2 and 3 but the reconnect's own records
    p.record("l1c000", CONTROL, orjson.dumps({"event": "connected"}), T + 200 * S)
    frame(p, T + 250 * S, payload=orjson.dumps([snapshot("a")]))
    assert rows_of(rows)[1:] == [(1, 1, 2, 2)]  # both books' connection was down as it ended
    p.finish()
    assert rows_of(rows)[2:] == [(4, 1, 2, 1)]  # b has had no new snapshot yet
    assert {r["lane"] for r in of(rows, "coverage_1m")} == {1}


def test_a_minute_cut_in_two_by_a_restart_is_counted_whole():
    rows, emit = collect()
    p = Processor(emit)
    for i in range(3):
        frame(p, T + i * S)
    saved = orjson.loads(orjson.dumps(p.state(), option=orjson.OPT_NON_STR_KEYS))
    p.finish()  # a clean stop writes the minute as far as it got, after its state was needed
    after = Processor(emit)
    after.restore(saved)
    frame(after, T + 30 * S)
    frame(after, T + 61 * S)
    assert rows_of(rows) == [(0, 3, 0, 0), (0, 4, 0, 0)]
    first, whole = of(rows, "coverage_1m")
    assert first["id"] == whole["id"]  # one row in the table: the one with more frames


def test_updates_that_came_late_and_the_connections_there_are():
    rows, emit = collect()
    p = Processor(emit, lane=1)
    frame(p, T, "l1c000", orjson.dumps([snapshot("a")]))
    frame(p, T, "l1c001", orjson.dumps([snapshot("b"), snapshot("c")]))

    def update(at: int, late_ms: int) -> None:
        change_a = change("a", 1, "BUY", "0.4", "1", "", "")
        frame(p, at, payload=message(at // 1_000_000 - late_ms, change_a))

    update(T + 1 * S, 5_000)
    update(T + 2 * S, 5_001)
    saved = orjson.loads(orjson.dumps(p.state(), option=orjson.OPT_NON_STR_KEYS))
    assert len(saved["receiving"]) == 2  # what the version before this one reads
    p = Processor(emit, lane=1)
    p.restore(saved)
    update(T + 3 * S, 90_000)
    p.record("l1c001", CONTROL, orjson.dumps({"event": "closed", "reason": "1006"}), T + 4 * S)
    frame(p, T + 60 * S)
    p.finish()
    counted = [
        (r["frames"], r["updates"], r["updates_late"], r["connections"]) for r in of(rows, "coverage_1m")
    ]
    assert counted == [(5, 3, 2, 2), (1, 1, 0, 2)]  # a connection that's down is still one


def test_an_older_state_starts_counting_with_its_first_frame():
    rows, emit = collect()
    p = Processor()
    frame(p, T + 1 * S)
    state = orjson.loads(orjson.dumps(p.state(), option=orjson.OPT_NON_STR_KEYS))
    del state["receiving"], state["receiving_updates"]
    after = Processor(emit)
    after.restore(state)
    frame(after, T + 30 * S)
    frame(after, T + 61 * S)
    assert rows_of(rows) == [(0, 1, 0, 0)]
