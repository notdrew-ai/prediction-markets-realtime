"""What every service's ``/metrics`` endpoint shares.

Each service keeps its own registry and adds the process's CPU, memory and open files
to it, so Prometheus can show which service uses which share of the host's two cores
without a container-level exporter.
"""

from __future__ import annotations

from prometheus_client import CollectorRegistry, ProcessCollector, start_http_server
from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily


def serve(registry: CollectorRegistry, port: int, addr: str = "0.0.0.0") -> None:  # noqa: S104 (container network)
    """Add process metrics and serve the registry; port 0 serves nothing."""
    if not port:
        return
    ProcessCollector(registry=registry)
    start_http_server(port, addr=addr, registry=registry)


def counter(name: str, documentation: str, value: float) -> CounterMetricFamily:
    """A counter read at scrape time (``name`` without ``_total``)."""
    return CounterMetricFamily(name, documentation, value=value)


def gauge(name: str, documentation: str, value: float) -> GaugeMetricFamily:
    return GaugeMetricFamily(name, documentation, value=value)


def by_label(
    family: type[CounterMetricFamily] | type[GaugeMetricFamily],
    name: str,
    documentation: str,
    label: str,
    values: dict[str, int] | dict[str, float],
) -> CounterMetricFamily | GaugeMetricFamily:
    """One sample per key of ``values`` (a copy, taken by the caller)."""
    metric = family(name, documentation, labels=[label])
    for key, value in sorted(values.items()):
        metric.add_metric([key], value)
    return metric
