"""Prometheus metrics for the sink, read from its loader's stats when Prometheus scrapes."""

from __future__ import annotations

from collections.abc import Iterator

from prometheus_client.core import CounterMetricFamily, Metric, SummaryMetricFamily
from prometheus_client.registry import Collector

from pmrt.metrics import by_label, counter, gauge
from pmrt.sink.clickhouse import SinkStats


class SinkCollector(Collector):
    def __init__(self, stats: SinkStats) -> None:
        self.stats = stats

    def collect(self) -> Iterator[Metric]:
        s = self.stats
        yield by_label(CounterMetricFamily, "pmrt_sink_rows", "Rows stored, by table", "table", dict(s.rows))
        yield counter("pmrt_sink_batches", "Batches stored and committed", s.batches)
        yield counter(
            "pmrt_sink_dead_letters",
            "Rows ClickHouse rejected, sent to the dead-letter topic",
            s.dead_letters,
        )
        yield counter("pmrt_sink_retries", "Inserts retried after an error", s.retries)
        yield SummaryMetricFamily(
            "pmrt_sink_insert_seconds",
            "Successful inserts and their time",
            count_value=s.inserts,
            sum_value=s.insert_seconds,
        )
        failing_since = s.failing_since
        yield gauge(
            "pmrt_sink_insert_failing",
            "1 while inserts are failing and being retried",
            int(failing_since is not None),
        )
        if failing_since is not None:
            yield gauge(
                "pmrt_sink_failing_since_timestamp_seconds",
                "When inserts started failing (unix seconds)",
                failing_since,
            )
        if s.last_stored is not None:
            yield gauge(
                "pmrt_sink_last_stored_timestamp_seconds",
                "When rows were last stored (unix seconds)",
                s.last_stored,
            )
