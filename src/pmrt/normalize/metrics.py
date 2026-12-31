"""Prometheus metrics for the normalizer, read when Prometheus scrapes.

The service already counts what its summary needs (records, rows by kind, books, seq
outcomes, how far behind capture it is), so this collector reads those counts at scrape
time and the hot loop pays nothing for metrics. Dicts are copied before they're read
(a copy is one step under the GIL), so a scrape never iterates one mid-update.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import TYPE_CHECKING

from prometheus_client.core import CounterMetricFamily, HistogramMetricFamily, Metric
from prometheus_client.registry import Collector

from pmrt.metrics import by_label, counter, gauge

if TYPE_CHECKING:
    from pmrt.normalize.histogram import LagHistogram
    from pmrt.normalize.service import Normalizer


class NormalizerCollector(Collector):
    def __init__(self, normalizer: Normalizer) -> None:
        self.normalizer = normalizer

    def collect(self) -> Iterator[Metric]:
        n = self.normalizer
        p = n.processor
        yield counter("pmrt_normalizer_records", "Raw records processed", n.records)
        yield by_label(
            CounterMetricFamily,
            "pmrt_normalizer_rows",
            "Derived rows published, by kind",
            "kind",
            dict(p.emitted),
        )
        yield counter(
            "pmrt_normalizer_dead_letters", "Raw frames sent to the dead-letter topic", n.dead_letters
        )
        yield counter(
            "pmrt_normalizer_seq_missing_updates", "Updates missed at the source (seq jumps)", p.missing
        )
        yield counter(
            "pmrt_normalizer_raw_records_missing",
            "Records that capture numbered and that never got here",
            p.records_missing,
        )
        # When, too: found right after a start, the first of them can be there before Prometheus
        # looks for the first time, and increase() would never see it
        yield gauge(
            "pmrt_normalizer_raw_records_missing_timestamp_seconds",
            "When the newest record behind missing ones was received (unix seconds; 0: none missing)",
            p.missed_ns / 1e9,
        )
        yield by_label(
            CounterMetricFamily,
            "pmrt_normalizer_seq_checks",
            "Book updates checked against seq, by outcome",
            "outcome",
            dict(p.seq),
        )
        yield book_checks(dict(p.check))
        yield by_label(
            CounterMetricFamily,
            "pmrt_normalizer_snapshots_compared",
            "Whole books from Polymarket against the rebuilt one at the same epoch and number, by result",
            "result",
            dict(p.levels),  # every result from the start, so the first of a kind is seen as an increase
        )
        yield by_label(
            CounterMetricFamily,
            "pmrt_normalizer_books_until_gaps",
            "Books that came again after a gap, by whether every change from before it had come",
            "result",
            dict(p.until_gaps),
        )
        yield by_label(
            CounterMetricFamily,
            "pmrt_normalizer_late_price_changes",
            "Price changes received more than 10 s after their own timestamp, by connection",
            "conn",
            dict(p.late_by_conn),
        )
        yield gauge("pmrt_normalizer_books", "Books in memory", len(p.tracks))
        yield counter(
            "pmrt_normalizer_books_evicted",
            "Books dropped because capture no longer subscribes their token (its market closed)",
            p.counts["books_evicted"],
        )
        yield gauge(
            "pmrt_normalizer_books_unsynced",
            "Books whose connection closed since their last snapshot",
            len(p.unsynced),
        )
        newest = max(dict(p.last_recv_ns).values(), default=0)
        if newest:
            yield gauge(
                "pmrt_normalizer_newest_received_timestamp_seconds",
                "When capture received the newest record processed (unix seconds)",
                newest / 1e9,
            )
        yield histogram(
            "pmrt_normalizer_receive_to_processed_seconds",
            "Capture's receive time to the record being processed",
            n.lag_ms,
        )
        yield histogram(
            "pmrt_normalizer_receive_to_delivered_seconds",
            "Capture's receive time to the broker having every row of that second",
            n.delivered_ms,
        )
        yield histogram(
            "pmrt_normalizer_source_lag_seconds",
            "Polymarket's event time to capture receiving it (price changes)",
            p.source_lag,
        )
        if n.checkpoint_path is not None:
            yield gauge(
                "pmrt_normalizer_checkpoint_interval_seconds",
                "Configured time between checkpoints",
                n.checkpoint_every_s,
            )
            yield counter("pmrt_normalizer_checkpoint_saves", "Checkpoints saved", n.saves_total)
            yield counter(
                "pmrt_normalizer_checkpoint_errors", "Checkpoints that failed to write", n.save_errors
            )
            if n.last_saved_unix is not None:
                last = n.saves[-1]
                yield gauge(
                    "pmrt_normalizer_checkpoint_last_saved_timestamp_seconds",
                    "When the last checkpoint was saved",
                    n.last_saved_unix,
                )
                yield gauge(
                    "pmrt_normalizer_checkpoint_last_save_seconds",
                    "How long the last save took",
                    last["seconds"],
                )
                yield gauge(
                    "pmrt_normalizer_checkpoint_last_pause_seconds",
                    "How long the last save paused processing (the rest is written in the background)",
                    last.get("paused_seconds", last["seconds"]),
                )
                yield gauge(
                    "pmrt_normalizer_checkpoint_last_bytes", "Size of the last checkpoint file", last["bytes"]
                )


def book_checks(checks: dict[str, int]) -> CounterMetricFamily:
    """Books checked against Polymarket's own best prices: ``source.state.outcome`` keys
    (``message.synced.match``) become three labels; other keys are diagnostics, left out."""
    metric = CounterMetricFamily(
        "pmrt_normalizer_book_checks",
        "Rebuilt best prices compared with Polymarket's, by source, sync state and outcome",
        labels=["source", "state", "outcome"],
    )
    for key, value in sorted(checks.items()):
        parts = key.split(".")
        if len(parts) == 3:
            metric.add_metric(parts, value)
    return metric


def histogram(name: str, documentation: str, h: LagHistogram) -> HistogramMetricFamily:
    """A Prometheus histogram from one of the service's millisecond histograms."""
    counts = list(h.counts)
    buckets: list[tuple[str, float]] = []
    seen = 0
    for bound, count in zip((*h.BOUNDS, None), counts, strict=True):
        seen += count
        buckets.append(("+Inf" if bound is None else _seconds(bound), seen))
    return HistogramMetricFamily(name, documentation, buckets=buckets, sum_value=h.sum_ms / 1e3)


def _seconds(ms: float) -> str:
    return f"{ms / 1e3:g}"
