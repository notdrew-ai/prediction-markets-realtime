"""The receive-order merge across partitions."""

from __future__ import annotations

from pmrt.normalize.merge import TimeOrderedMerge


class Msg:
    def __init__(self, partition: int, offset: int, recv_ns: int) -> None:
        self._p, self._o, self._r = partition, offset, recv_ns

    def partition(self) -> int:
        return self._p

    def offset(self) -> int:
        return self._o

    def headers(self):
        return [("kind", b"data"), ("recv_ns", str(self._r).encode())]


def released(merge: TimeOrderedMerge) -> list[tuple[int, int]]:
    return [(m.partition(), m.offset()) for m in merge.ready()]


def test_records_come_out_in_receive_order_across_partitions():
    merge = TimeOrderedMerge()
    merge.assign([0, 1])
    for m in (Msg(0, 0, 10), Msg(0, 1, 40), Msg(1, 0, 20), Msg(1, 1, 30)):
        merge.add(m)
    # partition 1 may still hold something older than 40 once 20 and 30 are out
    assert released(merge) == [(0, 0), (1, 0), (1, 1)]
    merge.end(1)
    assert released(merge) == [(0, 1)]


def test_a_partition_with_nothing_buffered_holds_back_the_rest_until_it_ends():
    merge = TimeOrderedMerge()
    merge.assign([0, 1, 2])
    merge.add(Msg(0, 0, 50))
    assert released(merge) == []  # 1 and 2 could still deliver something older
    assert merge.waiting_on() == {1, 2}
    merge.end(1)
    merge.add(Msg(2, 0, 70))
    assert released(merge) == [(0, 0)]
    merge.end(0)
    assert released(merge) == [(2, 0)]


def test_a_token_that_moved_partitions_is_applied_in_order_however_the_reads_interleave():
    # capture restarted: a token's old records are on partition 0, its new ones on 1
    old, new = [Msg(0, i, 100 + i) for i in range(3)], [Msg(1, i, 200 + i) for i in range(3)]
    merge = TimeOrderedMerge()
    merge.assign([0, 1])
    for m in new:  # the newer partition is read first
        merge.add(m)
    merge.end(1)
    assert released(merge) == []  # partition 0 might hold older records: it does
    for m in old:
        merge.add(m)
    merge.end(0)
    assert released(merge) == [(0, 0), (0, 1), (0, 2), (1, 0), (1, 1), (1, 2)]


def test_a_partition_far_ahead_is_paused_and_resumed_once_drained():
    merge = TimeOrderedMerge(high=3, low=2)
    merge.assign([0, 1])
    for i in range(5):
        merge.add(Msg(0, i, 10 + i))
    assert merge.to_pause() == {0} and merge.to_pause() == set()
    merge.add(Msg(1, 0, 100))
    merge.end(1)
    assert len(released(merge)) == 5  # all of 0 is older than 1's first record
    assert merge.to_resume() == {0}


def test_the_lag_histogram_reports_bucket_bounds():
    from pmrt.normalize.service import LagHistogram

    h = LagHistogram()
    for ms in [3] * 90 + [40] * 9 + [700]:
        h.add(ms)
    assert h.summary() == {"p50": 5, "p90": 5, "p99": 50, "p99.9": 1_000}
