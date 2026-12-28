"""Capture every frame of Polymarket's market channel into the raw topic.

Run: ``uv run python -m pmrt.capture --brokers localhost:19092``

Settings come from flags or environment variables (flags win). Kafka credentials come
only from the environment: ``KAFKA_SASL_USERNAME`` and ``KAFKA_SASL_PASSWORD``.
``--minutes`` stops that long after every connection is open (smoke tests); without it, capture runs until
SIGTERM or SIGINT, then flushes the sink. ``--summary-out`` writes per-session record
counts at exit, which ``pmrt.verify_raw`` compares with what reached the broker.

``--lanes N --lane I`` (or ``LANES`` and ``LANE``) captures only the markets in lane I of N,
into that lane's raw topic (see ``pmrt.lanes``). One lane, the default, is every market.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import logging
import os
import signal
import sys
import time
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pmrt import lanes, measure, soccer
from pmrt.capture import universe_cache
from pmrt.capture.connection import WS_URL
from pmrt.capture.listing import ListingRecorder
from pmrt.capture.metrics import Metrics
from pmrt.capture.results import PATIENCE, ResultRecorder
from pmrt.capture.service import CaptureService
from pmrt.capture.sinks import KafkaSink, MemorySink, Sink

log = logging.getLogger("pmrt.capture")


def env(name: str, default: str | None = None) -> str | None:
    value = os.environ.get(name)
    return value if value not in (None, "") else default


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--brokers", default=env("KAFKA_BROKERS"), help="host:port list; none = dry run")
    parser.add_argument("--lanes", type=int, default=int(env("LANES", "1") or 1), help="how many lanes")
    parser.add_argument("--lane", type=int, default=int(env("LANE", "0") or 0), help="this capture's lane")
    parser.add_argument("--topic", default=env("RAW_TOPIC"), help="default: the lane's raw topic")
    parser.add_argument("--volume-min", type=float, default=float(env("VOLUME_MIN", "1000") or 1000))
    parser.add_argument("--max-markets", type=int, default=None, help="cap the universe (tests)")
    parser.add_argument(
        "--tokens-per-connection", type=int, default=int(env("TOKENS_PER_CONNECTION", "494") or 494)
    )
    parser.add_argument("--refresh-s", type=float, default=float(env("UNIVERSE_REFRESH_S", "300") or 300))
    cache = env("UNIVERSE_CACHE")
    parser.add_argument(
        "--universe-cache",
        type=Path,
        default=Path(cache) if cache else None,
        help="save each listing here, and reconnect from it on a restart",
    )
    parser.add_argument(
        "--universe-cache-max-age-s",
        type=float,
        default=float(env("UNIVERSE_CACHE_MAX_AGE_S", "86400") or 86400),
        help="an older saved listing is ignored",
    )
    parser.add_argument("--metrics-port", type=int, default=int(env("METRICS_PORT", "9108") or 9108))
    parser.add_argument("--minutes", type=float, default=None, help="stop after this long")
    parser.add_argument("--summary-out", type=Path, default=None)
    parser.add_argument("--ws-url", default=env("WS_URL", WS_URL))
    parser.add_argument("--flush-timeout-s", type=float, default=60.0)
    parser.add_argument(
        "--pause-ms",
        type=float,
        default=float(env("READ_PAUSE_MS", "10") or 10),
        help="how long frames pile up between reads (0: read each as it arrives)",
    )
    parser.add_argument("--log-level", default=env("LOG_LEVEL", "INFO"))
    args = parser.parse_args(argv)
    try:
        args.topic = args.topic or lanes.raw_topic(args.lanes, args.lane)
    except ValueError as exc:
        parser.error(str(exc))
    return args


def run_loop(main: Any) -> Any:
    """uvloop where it's installed (Linux and macOS): a faster event loop for ~18k frames
    a second across ~66 sockets. The standard loop otherwise."""
    try:
        import uvloop
    except ImportError:
        return asyncio.run(main)
    return uvloop.run(main)


class StoppedError(Exception):
    """Capture has to stop, in the middle of a listing."""


def gamma(stop: asyncio.Event) -> Callable[..., Any]:
    """``measure.http_get_json`` until ``stop`` is set. A listing is hundreds of requests, which take
    minutes, in a thread that has to end before the process can. Without this a stop in the middle
    of one took that long, or until Docker lost patience, and every connection was down meanwhile."""

    def wait(seconds: float) -> None:
        until = time.monotonic() + seconds
        while time.monotonic() < until:
            if stop.is_set():
                raise StoppedError
            time.sleep(0.1)

    def get_json(url: str, params: dict[str, Any], **kwargs: Any) -> Any:
        if stop.is_set():
            raise StoppedError
        return measure.http_get_json(url, params, sleep=wait, **kwargs)

    return get_json


def make_sink(args: argparse.Namespace, metrics: Metrics) -> Sink:
    if not args.brokers:
        log.warning("no --brokers: dry run, records are kept in memory and discarded")
        return MemorySink()
    return KafkaSink.connect(
        args.brokers,
        args.topic,
        username=env("KAFKA_SASL_USERNAME"),
        password=env("KAFKA_SASL_PASSWORD"),
        mechanism=env("KAFKA_SASL_MECHANISM", "SCRAM-SHA-256") or "SCRAM-SHA-256",
        on_delivery=metrics.delivered,
    )


def summarize(
    service: CaptureService,
    sink: Sink,
    pending: int,
    started: float,
    listing: ListingRecorder | None = None,
    results: ResultRecorder | None = None,
) -> dict[str, Any]:
    sessions = []
    for conn in service.connections:
        sessions.extend(conn.finished_sessions)
    if listing is not None and listing.session.last_seq:
        sessions.append(listing.summary())
    return {
        "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(started)),
        "ended_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "connections": len(service.connections),
        "tokens": sum(len(c.tokens) for c in service.connections),
        "universe_refreshes": service.refreshes,
        "started_from_saved_universe": service.started_from_cache,
        "resumed_saved_plan": service.resumed_plan,
        "markets_named": listing.markets_written if listing is not None else 0,
        "results_written": results.results_written if results is not None else 0,
        "sessions": sessions,
        "records_numbered": sum(s["last_seq"] for s in sessions),
        "sink": sink.stats(),
        "pending_after_flush": pending,
        "closes": _merge(c.closes for c in service.connections),
        "packets": sum(c.packets for c in service.connections),
        "packets_out_of_order": sum(c.out_of_order for c in service.connections),
    }


def _merge(counters: Any) -> dict[str, int]:
    total: dict[str, int] = {}
    for counter in counters:
        for key, value in counter.items():
            total[key] = total.get(key, 0) + value
    return dict(sorted(total.items(), key=lambda kv: -kv[1]))


async def amain(args: argparse.Namespace) -> dict[str, Any]:
    metrics = Metrics()
    if args.metrics_port:
        metrics.serve(args.metrics_port)
    sink = make_sink(args, metrics)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop.set)
    get_json = gamma(stop)

    def fetch() -> measure.Universe:
        listed = measure.fetch_universe(
            args.volume_min,
            max_markets=args.max_markets,
            also=soccer.listings(datetime.now(UTC)),
            get_json=get_json,
        )
        universe = lanes.keep(listed, args.lanes, args.lane)
        metrics.universe_refresh.set(time.time())
        if args.lanes == 1:
            log.info("universe: %d markets, %d tokens", universe.markets_used, len(universe.tokens))
        else:
            log.info(
                "universe: %d of %d markets in lane %d of %d, %d tokens",
                universe.markets_used,
                listed.markets_used,
                args.lane,
                args.lanes,
                len(universe.tokens),
            )
        if universe.market_info:
            results.look(universe.market_info)
        return universe

    listing = ListingRecorder(sink)
    results = ResultRecorder(
        sink,
        listing.session,
        path=args.universe_cache and args.universe_cache.with_name("waiting-for-results.json"),
        lanes=args.lanes,
        lane=args.lane,
        get_json=lambda url, params: get_json(url, params, **PATIENCE),
    )

    def on_planned(universe: measure.Universe, plan: list[list[str]]) -> None:
        """Record the names of new or changed markets, and what the closed ones paid, in the
        raw topic, and save each listing the service applied, with each connection's tokens."""
        named, resolved = listing.record(universe), results.record()
        metrics.results_waiting.set(results.overdue())
        if named or resolved:
            log.info("named %d new or changed markets, and wrote %d results", named, resolved)
        if args.universe_cache and universe.tokens:
            try:
                universe_cache.save(
                    args.universe_cache, universe, args.volume_min, plan, lanes=args.lanes, lane=args.lane
                )
            except OSError:
                log.exception("couldn't save the universe to %s", args.universe_cache)

    cached = cached_plan = None
    if args.universe_cache:
        saved = universe_cache.load(
            args.universe_cache,
            args.volume_min,
            args.universe_cache_max_age_s,
            lanes=args.lanes,
            lane=args.lane,
        )
        if saved is not None:
            cached, saved_unix, cached_plan = saved
            metrics.universe_refresh.set(saved_unix)
            log.info(
                "reconnecting from the saved universe (%d tokens, %.0f s old, %s); listing again now",
                len(cached.tokens),
                time.time() - saved_unix,
                f"same {len(cached_plan)} connections" if cached_plan else "dealt again",
            )

    def on_plan(connections: int, tokens: int) -> None:
        metrics.connections.set(connections)
        metrics.tokens.set(tokens)

    def on_started() -> None:
        if args.minutes:  # timed from when every connection is open, not from the listing
            loop.call_later(args.minutes * 60, stop.set)

    service = CaptureService(
        sink,
        fetch,
        max_tokens=args.tokens_per_connection,
        refresh_s=args.refresh_s,
        pause_s=args.pause_ms / 1000,
        url=args.ws_url,
        events=metrics,
        on_stats=metrics.sink_stats,
        on_plan=on_plan,
        on_started=on_started,
        cached=cached,
        cached_plan=cached_plan,
        on_planned=on_planned,
        name_prefix=lanes.connection_prefix(args.lanes, args.lane),
    )
    started = time.time()
    await service.run(stop)
    pending = await asyncio.to_thread(sink.flush, args.flush_timeout_s)
    summary = {"lanes": args.lanes, "lane": args.lane, "topic": args.topic}
    summary |= summarize(service, sink, pending, started, listing, results)
    log.info("stopped: %s", json.dumps({k: v for k, v in summary.items() if k != "sessions"}))
    return summary


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(
        level=args.log_level.upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        stream=sys.stdout,
    )
    logging.getLogger("picows").setLevel(logging.WARNING)  # two lines per connection otherwise
    summary = run_loop(amain(args))
    if args.summary_out:
        args.summary_out.parent.mkdir(parents=True, exist_ok=True)
        args.summary_out.write_text(json.dumps(summary, indent=2) + "\n")
    lost = (
        summary["sink"].get("failed", 0) + summary["sink"].get("dropped", 0) + summary["pending_after_flush"]
    )
    return 1 if lost else 0


if __name__ == "__main__":
    raise SystemExit(main())
