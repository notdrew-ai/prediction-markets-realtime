"""What the platform did on its host over some hours, in numbers: read from its Prometheus, and the
gaps from its ClickHouse.

    python -m pmrt.hostreport --start 2026-12-23T00:00Z --hours 5

How many frames came in and when most of them did, how late they were already, how much CPU
each process used, how far the normalizers ran behind, how both grow with the load, what was
going on at their slowest moments, how fast the broker and the disk answered, how well the rebuilt
books agree with Polymarket's own, and what went wrong: gaps and why, and alerts. The Server
workflow asks the host for it (``measure`` in infra/vm/remote.sh), so a number in the README or an
ADR comes with a run anyone can open. Rates, times and counts, no market data.
"""

from __future__ import annotations

import argparse
import itertools
import json
import os
import re
import sys
import time
import urllib.parse
import urllib.request
from collections.abc import Callable
from datetime import UTC, datetime
from statistics import median
from typing import Any

import orjson

from pmrt.sink.clickhouse import ClickHouseHttp

PROMETHEUS = "http://prometheus:9090"  # its name on compose's network
STEP_S = 60
LOOK_S = 15  # how often Prometheus looks at the host
MOST_POINTS = 10_000  # in one answer; Prometheus gives at most 11,000
BUSIEST = 15  # minutes
MINUTE_S, DAY_S = 60, 86_400
BAND = 1000  # frames a second: minutes this close in load are looked at together ...
FEWEST = 5  # ... if there are at least this many of them
SLOWEST = 3  # moments to look at closely, at least APART_S from each other
APART_S = 600
STAGES = {  # how long after capture received a frame: histograms
    "acknowledged_by_the_broker": "pmrt_capture_delivery_seconds",
    "processed_by_the_normalizer": "pmrt_normalizer_receive_to_processed_seconds",
    "with_all_its_rows_in_the_broker": "pmrt_normalizer_receive_to_delivered_seconds",
}

LATE_S = (1, 5, 10, 30)  # after Polymarket's own time on an update
GOAL_S, GOAL_FOR_S = 5, 600  # NormalizerSlow: p99 until every row is in the broker, and for how long
RARE = 8  # gaps with a reason that only so many have are listed one by one
BEHIND, CLOSED = "seconds behind", "connections closed"  # of what's measured at each step
PRODUCE = 'redpanda_kafka_request_latency_seconds_{}{{redpanda_request="produce"}}'  # the broker's own

Get = Callable[[str, dict[str, Any]], Any]  # an API path and its parameters -> the answer
Series = dict[str, dict[int, float]]  # a label -> unix time -> value


def http_get(base: str) -> Get:
    def get(path: str, params: dict[str, Any]) -> Any:
        url = f"{base}/api/v1/{path}?{urllib.parse.urlencode(params)}"
        with urllib.request.urlopen(url, timeout=60) as response:  # noqa: S310 (our own Prometheus)
            return json.load(response)["data"]["result"]

    return get


class Window:
    """Queries over one stretch of time. Series are keyed by the one label asked for."""

    def __init__(self, get: Get, start: int, end: int) -> None:
        self.get, self.start, self.end = get, start, end
        self.span = f"{end - start}s"

    def series(self, expr: str, label: str = "", step: int = STEP_S) -> Series:
        out: Series = {}
        for start in range(self.start, self.end + 1, step * MOST_POINTS):
            end = min(self.end, start + step * (MOST_POINTS - 1))
            for s in self.get("query_range", {"query": expr, "start": start, "end": end, "step": step}):
                values = {int(t): float(v) for t, v in s["values"] if v != "NaN"}
                out.setdefault(_name(s["metric"], label), {}).update(values)
        return out

    def total(self, expr: str, label: str = "") -> dict[str, float]:
        """One value per series for the whole window: ``$`` in the expression is its length."""
        found = self.get("query", {"query": expr.replace("$", self.span), "time": self.end})
        return {_name(s["metric"], label): float(s["value"][1]) for s in found if s["value"][1] != "NaN"}


def _name(metric: dict[str, str], label: str) -> str:
    return " ".join(metric[part] for part in label.split() if metric.get(part)) or "all"


def utc(at: float) -> str:
    return datetime.fromtimestamp(at, UTC).strftime("%Y-%m-%dT%H:%MZ")


def spread(values: dict[int, float], digits: int = 0) -> dict[str, Any]:
    """The mean, the usual (median) and busy (p95) minute, and the most, with when it was."""
    if not values:
        return {}
    ordered = sorted(values.values())
    at = max(values, key=lambda t: values[t])

    def rounded(value: float) -> float:
        return round(value, digits) if digits else round(value)

    return {
        "mean": rounded(sum(ordered) / len(ordered)),
        "p50": rounded(ordered[len(ordered) // 2]),
        "p95": rounded(ordered[min(len(ordered) - 1, int(len(ordered) * 0.95))]),
        "max": rounded(values[at]),
        "max_at": utc(at),
    }


def summed(series: Series) -> dict[int, float]:
    """All series together, at the times every one of them has a value."""
    if not series:
        return {}
    times = set.intersection(*(set(values) for values in series.values()))
    return {t: sum(values[t] for values in series.values()) for t in sorted(times)}


def busiest(values: dict[int, float], minutes: int = BUSIEST) -> tuple[int, int] | None:
    """The stretch of so many minutes with the most frames, as (first, last) time."""
    times = sorted(values)
    if len(times) < minutes:
        return None
    first = max(range(len(times) - minutes + 1), key=lambda i: sum(values[t] for t in times[i : i + minutes]))
    return times[first], times[first + minutes - 1]


def report(get: Get, start: int, end: int, store: ClickHouseHttp | None = None) -> dict[str, Any]:
    window = Window(get, start, end)
    gaps = read_gaps(store, start, end) if store else []
    frames = window.series("sum by (lane) (rate(pmrt_capture_frames_total[1m]))", "lane")
    everything = summed(frames)
    cores = window.series("pmrt:process_cpu:cores", "job lane")
    busy = window.series('sum(rate(node_cpu_seconds_total{mode!="idle"}[1m]))')
    given = window.series("sum(rate(node_cpu_seconds_total[1m]))")
    disk = window.series(
        "sum(node_filesystem_size_bytes{mountpoint='/'} - node_filesystem_avail_bytes{mountpoint='/'})"
    )
    used = list(disk.get("all", {}).values())
    memory = window.series("min_over_time(node_memory_MemAvailable_bytes[1m]) / 1e9")
    minutes, looks = _measured(window, MINUTE_S), _measured(window, LOOK_S)
    out: dict[str, Any] = {
        "from": utc(start),
        "to": utc(end),
        "frames_a_second": {"all": spread(everything)}
        | {f"lane {lane}": spread(values) for lane, values in sorted(frames.items())},
        "how_late_updates_arrive": _lateness(window),
        "lost_time": lost_time(window, gaps),
        "by_day": _days(window, gaps),
        "the_sockets": _sockets(window),
        "cores": {name: spread(values, 2) for name, values in sorted(cores.items())}
        | {
            "host, busy": spread(busy.get("all", {}), 2),
            "host, all the CPU time it was given": spread(given.get("all", {}), 2),
        },
        "seconds_after_capture_received_it": {
            stage: _delay(window, metric) for stage, metric in STAGES.items()
        },
        "seconds_until_stored": until_stored(store, start, end) if store else {},
        "least_cpu_time_the_host_was_given": least(given.get("all", {})),
        "least_memory_available_gb": least(memory.get("all", {})),
        "the_broker": _broker(window),
        "the_disk": _disk(window),
        "the_usual_minute_after_a_quarter_hour": _rhythm(minutes, every_s=15 * MINUTE_S, step_s=MINUTE_S),
        "the_usual_five_minutes_by_15_seconds": _rhythm(looks, every_s=5 * MINUTE_S, step_s=LOOK_S),
        "the_slowest_moments_by_15_seconds": slowest(looks),
        "minutes_over_the_goal": over_the_goal(window),
        "books_against_polymarkets_own": _books(window),
        "gaps": why_cut(gaps, start),
        "longest_seconds_the_host_stood_still": _standstills(window),
        "capture_buffer": {
            "most_bytes_waiting": _whole(
                window.total('max(max_over_time(pmrt_capture_sink{stat="overflow_bytes"}[$]))')
            ),
            "frames_dropped": _whole(window.total('sum(increase(pmrt_capture_sink{stat="dropped"}[$]))')),
        },
        "minutes_alerts_fired": {
            name: len(values)
            for name, values in sorted(
                window.series(
                    'max by (alertname) (ALERTS{alertstate="firing", severity!="none"})', "alertname"
                ).items()
            )
        },
        "disk_used_gb": {"at_the_start": round(used[0] / 1e9, 1), "at_the_end": round(used[-1] / 1e9, 1)}
        if used
        else {},
    }
    if (peak := busiest(everything)) is not None:
        out[f"busiest_{BUSIEST}_minutes"] = _peak(window, frames, cores, busy, peak)
    out["the_usual_minute_by_load"] = _by_load(window, frames, cores) | {
        "host": bands(everything, {"cores busy": busy.get("all", {})})
    }
    return out


def _lateness(window: Window) -> dict[str, Any]:
    """How long after Polymarket's own time on them the price changes reached capture. When a
    connection falls behind, everything on it comes late, so a minute counts as late if that's
    more than one in a hundred."""
    metric = "pmrt_normalizer_source_lag_seconds"

    def share(seconds: int, over: str) -> str:
        in_time = f'sum(increase({metric}_bucket{{le=~"{seconds}|{seconds}.0"}}[{over}]))'
        return f"100 * (1 - {in_time} / sum(increase({metric}_count[{over}])))"

    minutes = window.series(share(LATE_S[-1], "1m")).get("all", {})
    return {
        f"over_{s}_s_pct": round(value, 3) for s in LATE_S for value in window.total(share(s, "$")).values()
    } | {
        f"minutes_with_over_1_pct_later_than_{LATE_S[-1]}_s": sum(value > 1 for value in minutes.values()),
        "of_minutes": len(minutes),
    }


def lost_time(window: Window, gaps: list[dict[str, Any]]) -> dict[str, Any]:
    """For each lane, how much of the time its books weren't followed, on average: the seconds of
    all its connections' gaps, of all the seconds they had. And for how long every one of them was down
    at once, so the lane got nothing."""
    planned = "(pmrt_capture_connections > 0)[$:1m]"
    usual = window.total(f"avg by (lane) (avg_over_time({planned}))", "lane")
    fewest = window.total(f"min by (lane) (min_over_time({planned}))", "lane")
    out = {}
    for lane in sorted(usual):
        spans = [
            (max(gap["at"], window.start * 1000), min(gap["until"], window.end * 1000))
            for gap in gaps
            if gap["kind"] == "session" and _lane(gap["conn"]) == lane
        ]
        spans = [(first, last) for first, last in spans if last > first]
        edges = sorted([(first, 1) for first, _ in spans] + [(last, -1) for _, last in spans])
        down = dark = 0
        for (at, step), (after, _) in itertools.pairwise(edges):
            down += step
            dark += after - at if down >= fewest[lane] else 0
        lost = sum(last - first for first, last in spans) / 1000
        out[f"lane {lane}"] = {
            "connections": round(usual[lane], 1),
            "fewest_connections": round(fewest[lane]),
            "seconds_lost_on_all_of_them": round(lost),
            "out_of_date_pct": round(100 * lost / usual[lane] / (window.end - window.start), 4),
            "seconds_with_every_one_down": round(dark / 1000, 1),
        }
    return out


def _lane(conn: str) -> str:
    return conn.partition("c")[0].removeprefix("l") or "0"


def _days(window: Window, gaps: list[dict[str, Any]]) -> dict[str, Any]:
    """The lost time of each day (UTC) in the window, and the share of the price changes that came more
    than 5 seconds after Polymarket's own time on them."""
    metric, days = "pmrt_normalizer_source_lag_seconds", {}
    for start in range(window.start // DAY_S * DAY_S, window.end, DAY_S):
        day = Window(window.get, max(start, window.start), min(start + DAY_S, window.end))
        late = day.total(
            f'100 * (1 - sum by (lane) (increase({metric}_bucket{{le=~"5|5.0"}}[$])) '
            f"/ sum by (lane) (increase({metric}_count[$])))",
            "lane",
        )
        late = {f"lane {lane}": round(share, 3) for lane, share in late.items()}
        days[utc(start)[:10]] = {
            lane: lost | {"over_5_s_pct": late.get(lane)} for lane, lost in lost_time(day, gaps).items()
        }
    return days


def _sockets(window: Window) -> dict[str, Any]:
    """Why updates come late: packets that came after a hole were held up by one that got lost on
    the way, and bytes that wait to be read are held up by capture."""

    def usual(expr: str, digits: int = 0) -> dict[str, Any]:
        return spread(window.series(expr).get("all", {}), digits)

    packets = "sum(rate(pmrt_capture_packets_total[1m]))"
    return {
        "packets_a_second": usual(packets),
        "out_of_order_pct": usual(
            f"100 * sum(rate(pmrt_capture_packets_out_of_order_total[1m])) / {packets}", 3
        ),
        "kb_waiting_to_be_read": usual("sum(pmrt_capture_unread_bytes) / 1000"),
    }


def _answers(q: float, over: str) -> str:
    return f"histogram_quantile({q}, sum by (le) (rate({PRODUCE.format('bucket')}[{over}])))"


def _broker(window: Window) -> dict[str, Any]:
    """How many requests with rows or frames the broker got (each holds one partition's), and
    how long it took to answer them: once they're on the disk."""
    worst = window.series(_answers(0.99, "5m")).get("all", {})
    return {
        "requests_a_second": spread(
            window.series(f"sum(rate({PRODUCE.format('count')}[1m]))").get("all", {})
        ),
        "seconds_to_answer": {
            name: round(value, 3)
            for name, q in (("p50", 0.5), ("p90", 0.9), ("p99", 0.99))
            for value in window.total(_answers(q, "$")).values()
        }
        | {
            "p99_of_the_worst_5_minutes": spread(worst, 2).get("max"),
            "worst_at": spread(worst, 2).get("max_at"),
        },
    }


def _disk(window: Window) -> dict[str, Any]:
    """What was asked of the disk, and how long it took over a flush: the broker answers a
    request when the disk says that its data would survive a power cut."""

    def usual(expr: str, digits: int = 0) -> dict[str, Any]:
        return spread(window.series(expr).get("all", {}), digits)

    flushes = "sum(rate(node_disk_flush_requests_total[1m]))"
    return {
        "flushes_a_second": usual(flushes),
        "ms_a_flush": usual(
            f"1000 * sum(rate(node_disk_flush_requests_time_seconds_total[1m])) / ({flushes} > 0)", 1
        ),
        "mb_written_a_second": usual("sum(rate(node_disk_written_bytes_total[1m])) / 1e6", 1),
        "share_of_the_time_something_waited_for_it": usual(
            "sum(rate(node_pressure_io_waiting_seconds_total[1m]))", 2
        ),
    }


def least(values: dict[int, float]) -> dict[str, Any]:
    """The lowest value there was, and when, next to the lowest twentieth."""
    if not values:
        return {}
    at = min(values, key=lambda t: values[t])
    p5 = sorted(values.values())[int(len(values) * 0.05)]
    return {"p5": round(p5, 2), "min": round(values[at], 2), "min_at": utc(at)}


def _measured(window: Window, step_s: int) -> Series:
    """How far behind the normalizers were at each step, and what can hold them up: what came in,
    the CPU time, the broker, connections that closed."""
    if (window.end - window.start) // step_s > MOST_POINTS:
        return {}
    over = f"{max(2 * LOOK_S, step_s)}s"  # a rate needs two looks

    def at_each_step(expr: str, label: str = "") -> Series:
        return window.series(expr.replace("$over", over), label, step_s)

    measured = {
        "frames a second": at_each_step("sum(rate(pmrt_capture_frames_total[$over]))").get("all", {}),
        "host, cores given": at_each_step("sum(rate(node_cpu_seconds_total[$over]))").get("all", {}),
        "host, cores busy": at_each_step('sum(rate(node_cpu_seconds_total{mode!="idle"}[$over]))').get(
            "all", {}
        ),
        "host, share of the time something waited for a CPU": at_each_step(
            "sum(rate(node_pressure_cpu_waiting_seconds_total[$over]))"
        ).get("all", {}),
        **{
            f"lane {lane}, {what}, p99": values
            for what, stage in (
                (BEHIND, "processed_by_the_normalizer"),
                ("seconds until its rows are in the broker", "with_all_its_rows_in_the_broker"),
            )
            for lane, values in sorted(at_each_step(_quantile(0.99, STAGES[stage], over), "lane").items())
        },
        "broker, seconds to answer, p99": at_each_step(_answers(0.99, over)).get("all", {}),
        CLOSED: at_each_step("sum(increase(pmrt_capture_closes_total[$over]))").get("all", {}),
    }
    return {name: values for name, values in measured.items() if values}


def _rhythm(measured: Series, *, every_s: int, step_s: int) -> dict[str, list[float | None]]:
    """The usual value at each step of a rhythm. Every quarter hour each book is written. And a
    small server shares its machine with other customers': if their scheduled jobs, which like to
    start at every fifth minute, take time from it, the host is given less CPU time then."""
    usual = {name: by_step(values, every_s, step_s) for name, values in measured.items() if name != CLOSED}
    if step_s >= MINUTE_S and CLOSED in measured:  # they're too rare to have a usual minute
        usual[f"{CLOSED}, all of them"] = by_step(measured[CLOSED], every_s, step_s, sum)
    return usual


def slowest(measured: Series) -> list[dict[str, Any]]:
    """The moments a normalizer was furthest behind, each with what was going on from a minute
    before to a minute after: a usual minute doesn't show what made one of them slow."""
    behind: dict[int, float] = {}
    for name, values in measured.items():
        if f"{BEHIND}, p99" in name:
            behind |= {t: max(value, behind.get(t, 0.0)) for t, value in values.items()}
    moments: list[int] = []
    for t in sorted(behind, key=lambda t: -behind[t]):
        if len(moments) < SLOWEST and all(abs(t - other) >= APART_S for other in moments):
            moments.append(t)
    return [
        {"from": datetime.fromtimestamp(steps[0], UTC).strftime("%Y-%m-%dT%H:%M:%SZ")}
        | {
            name: [round(values[t], 2) if t in values else None for t in steps]
            for name, values in measured.items()
        }
        for steps in (range(t - MINUTE_S, t + MINUTE_S + 1, LOOK_S) for t in sorted(moments))
    ]


def by_step(
    values: dict[int, float],
    every_s: int,
    step_s: int,
    of: Callable[[list[float]], float] = median,
) -> list[float | None]:
    """One value (the median) for each step of a rhythm. A value stands at the end of its step."""
    steps: list[list[float]] = [[] for _ in range(every_s // step_s)]
    for t, value in values.items():
        steps[(t - step_s) % every_s // step_s].append(value)
    return [round(of(found), 2) if found else None for found in steps]


def read_gaps(store: ClickHouseHttp, start: int, end: int) -> list[dict[str, Any]]:
    """Every time a connection was cut, from the table that has each one and why, and the updates that
    were missed. (Prometheus counts them too, but not the first of a reason after a restart.)"""
    first, last = start * 1000, end * 1000
    text = store.query(
        "SELECT kind, if(kind = 'session', intDiv(from_ns, 1000000), ts) AS at, "  # noqa: S608
        "if(kind = 'session', intDiv(to_ns, 1000000), ts) AS until, "
        "ifNull(conn, '') AS conn, ifNull(reason, '') AS reason, ifNull(missing, 0) AS missing "
        f"FROM pm.gaps FINAL WHERE until >= {first} AND at < {last} ORDER BY at, conn FORMAT JSONEachRow"
    )
    return [orjson.loads(line) for line in text.splitlines()]


def until_stored(store: ClickHouseHttp, start: int, end: int) -> dict[str, Any]:
    """From Polymarket's own time on an event until ClickHouse had its row, of every row there is: the
    whole way, with what's late at the source. (What came again after a crash counts from then.)"""
    took = "greatest(toUnixTimestamp64Milli(_inserted) - ts, 0)"
    out = {}
    for table in ("tob", "trades"):
        rows, times, late = orjson.loads(
            store.query(
                f"SELECT count(), quantilesTiming(0.5, 0.9, 0.99)({took}), countIf({took} > {GOAL_S * 1000}) "  # noqa: S608
                f"FROM pm.{table} WHERE ts >= {start * 1000} AND ts < {end * 1000} "
                "SETTINGS max_threads = 2 FORMAT JSONCompactEachRow"
            )
        )
        if rows:
            p50, p90, p99 = (round(ms / 1000, 2) for ms in times)
            late_pct = round(100 * late / rows, 3)
            out[table] = {"rows": rows, "p50": p50, "p90": p90, "p99": p99, f"over_{GOAL_S}_s_pct": late_pct}
    return out


def why_cut(gaps: list[dict[str, Any]], start: int) -> dict[str, Any]:
    """The gaps that began in the window, by reason, and the minutes with the most of them: when many
    are cut at once it's the network, the source or the host, and not one stalled connection."""
    began = [gap for gap in gaps if gap["at"] >= start * 1000]
    cut = [gap | {"seconds": (gap["until"] - gap["at"]) / 1000} for gap in began if gap["kind"] == "session"]
    reasons: dict[str, list[dict[str, Any]]] = {}
    minutes: dict[int, dict[str, int]] = {}
    for gap in cut:
        reasons.setdefault(gap["reason"], []).append(gap)
        minute = minutes.setdefault(gap["at"] // 60_000 * 60, {})
        minute[gap["reason"]] = minute.get(gap["reason"], 0) + 1
    most = sorted(minutes, key=lambda t: -sum(minutes[t].values()))[:5]
    return {
        "recorded": len(cut),
        "updates_missed": sum(gap["missing"] for gap in began),
        "by_reason": {
            reason: {
                "gaps": len(found),
                "usual_seconds": round(median(gap["seconds"] for gap in found), 1),
                "longest_seconds": round(max(gap["seconds"] for gap in found), 1),
            }
            for reason, found in sorted(reasons.items(), key=lambda pair: -len(pair[1]))
        },
        "minutes_with_the_most": [{"at": utc(t), **minutes[t]} for t in sorted(most)],
        "each_of_the_rare_ones": [
            {
                "from": datetime.fromtimestamp(gap["at"] / 1000, UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "connection": gap["conn"],
                "seconds": round(gap["seconds"], 1),
                "reason": gap["reason"],
            }
            for gap in cut
            if len(reasons[gap["reason"]]) <= RARE
        ],
    }


def over_the_goal(window: Window) -> dict[str, list[dict[str, Any]]]:
    """For each lane, when the slowest hundredth of what came in took over 5 seconds until all its rows
    were in the broker, for 10 minutes or longer: that's when NormalizerSlow rings."""
    found = window.series(_quantile(0.99, STAGES["with_all_its_rows_in_the_broker"], "5m"), "lane")
    return {f"lane {lane}": stretches(values) for lane, values in sorted(found.items())}


def stretches(values: dict[int, float]) -> list[dict[str, Any]]:
    """The times the values stayed over the goal for that long."""
    out: list[dict[str, Any]] = []
    now: dict[int, float] = {}
    for t, value in [*sorted(values.items()), (0, 0.0)]:
        if value > GOAL_S:
            now[t] = value
            continue
        if now and max(now) - min(now) >= GOAL_FOR_S:
            minutes = (max(now) - min(now)) // 60
            out.append(
                {"from": utc(min(now)), "minutes": minutes, "most_seconds": round(max(now.values()), 1)}
            )
        now = {}
    return out


def _books(window: Window) -> dict[str, Any]:
    """The rebuilt books against what Polymarket says of the same moment: the best prices after every
    update, and every level whenever it sends a whole book. And of the books that came again after a gap,
    how many had missed a change from before it."""

    def compared(metric: str, label: str, same: str) -> dict[str, Any]:
        counted = window.total(f"sum by ({label}) (increase({metric}[$]))", label)
        found = {result: round(n) for result, n in counted.items()}
        total = sum(found.values())
        return {
            "compared": total,
            "the_same_pct": round(100 * found.get(same, 0) / total, 4) if total else None,
            "different": {k: n for k, n in sorted(found.items()) if k != same and n},
        }

    checks = 'pmrt_normalizer_book_checks_total{source="message", state="synced"}'
    return {
        "best_prices": compared(checks, "outcome", "match"),
        "every_level": compared("pmrt_normalizer_snapshots_compared_total", "result", "same"),
        "until_a_gap": compared("pmrt_normalizer_books_until_gaps_total", "result", "nothing missed"),
    }


def _standstills(window: Window) -> list[dict[str, Any]]:
    """The longest times between two of Prometheus's looks at its own host, over twice what
    they should be. Nothing on the server ran then: its provider paused it, or it was off."""
    step = max(LOOK_S, -(-(window.end - window.start) // MOST_POINTS))
    series = window.series("timestamp(node_load1)", step=step).values()
    looks = sorted({at for values in series for at in values.values()})
    waits = [(after - before, after) for before, after in itertools.pairwise(looks)]
    longest = sorted((w for w in waits if w[0] > 2 * step), reverse=True)[:5]
    return [{"until": utc(at), "seconds": round(wait)} for wait, at in sorted(longest, key=lambda w: w[1])]


def _by_load(window: Window, frames: Series, cores: Series) -> dict[str, Any]:
    """For each lane: its processes' CPU, and how far behind its normalizer ran (p99), at each
    load it had. Where these lines go is how much more a lane can take."""
    behind = window.series(_quantile(0.99, STAGES["processed_by_the_normalizer"], "1m"), "lane")
    return {
        f"lane {lane}": bands(
            rates,
            {f"{job}, cores": cores.get(f"{job} {lane}".strip(), {}) for job in ("capture", "normalizer")}
            | {"seconds behind, p99": behind.get(lane, {})},
        )
        for lane, rates in sorted(frames.items())
    }


def bands(load: dict[int, float], measured: dict[str, dict[int, float]]) -> dict[str, dict[str, float]]:
    """The minutes sorted into bands of load, and in each the median of what's measured: a
    restart in one minute doesn't move it."""
    minutes: dict[int, list[int]] = {}
    for t, frames in load.items():
        minutes.setdefault(int(frames // BAND * BAND), []).append(t)
    out: dict[str, dict[str, float]] = {}
    for band, times in sorted(minutes.items()):
        if len(times) >= FEWEST:
            found = {name: [values[t] for t in times if t in values] for name, values in measured.items()}
            out[f"{band}-{band + BAND} a second"] = {"minutes": len(times)} | {
                name: round(median(values), 2) for name, values in found.items() if values
            }
    return out


def _peak(
    window: Window, frames: Series, cores: Series, busy: Series, peak: tuple[int, int]
) -> dict[str, Any]:
    first, last = peak
    quarter = Window(window.get, first - MINUTE_S, last)  # each minute's rate is of the one before it

    def mean(values: dict[int, float]) -> float:
        inside = [v for t, v in values.items() if first <= t <= last]
        return sum(inside) / len(inside) if inside else 0.0

    rates = {lane: mean(values) for lane, values in frames.items()}
    return {
        "from": utc(first),
        "frames_a_second": {"all": round(sum(rates.values()))}
        | {f"lane {lane}": round(rate) for lane, rate in sorted(rates.items())},
        "cores": {name: round(mean(values), 2) for name, values in sorted(cores.items())}
        | {"host, busy": round(mean(busy.get("all", {})), 2)},
        "cpu_us_a_frame": {
            name: round(mean(values) / rates[lane] * 1e6)
            for name, values in sorted(cores.items())
            for lane in name.split()[1:]
            if rates.get(lane)
        },
        "seconds_after_capture_received_it_p99": {
            stage: {
                f"lane {lane}": round(p99, 2)
                for lane, p99 in sorted(quarter.total(_quantile(0.99, metric, "$"), "lane").items())
            }
            for stage, metric in STAGES.items()
        },
    }


def _quantile(q: float, metric: str, over: str) -> str:
    return f"histogram_quantile({q}, sum by (lane, le) (rate({metric}_bucket[{over}])))"


def _delay(window: Window, metric: str) -> dict[str, Any]:
    """The usual and the slow ends of one stage's delay, per lane."""

    p50 = window.total(_quantile(0.5, metric, "$"), "lane")
    p99 = window.total(_quantile(0.99, metric, "$"), "lane")
    in_time = f'sum by (lane) (increase({metric}_bucket{{le=~"5|5.0"}}[$]))'
    late = window.total(f"1 - {in_time} / sum by (lane) (increase({metric}_count[$]))", "lane")
    worst = window.series(_quantile(0.99, metric, "5m"), "lane")
    return {
        f"lane {lane}": {
            "p50": round(p50[lane], 2),
            "p99": round(p99[lane], 2),
            "share_over_5": round(late.get(lane, 0.0), 5),
            "p99_of_the_worst_5_minutes": spread(worst.get(lane, {}), 2).get("max"),
            "worst_at": spread(worst.get(lane, {}), 2).get("max_at"),
        }
        for lane in sorted(p99)
        if lane in p50
    }


def _whole(values: dict[str, float]) -> int:
    return round(sum(values.values()))


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="python -m pmrt.hostreport", description=__doc__)
    parser.add_argument("--start", required=True, help="UTC, as in 2026-12-23T00:00Z")
    parser.add_argument("--hours", type=float, required=True)
    parser.add_argument("--prometheus", default=PROMETHEUS)
    args = parser.parse_args(argv)
    args.start = int(datetime.strptime(args.start, "%Y-%m-%dT%H:%MZ").replace(tzinfo=UTC).timestamp())
    args.end = min(int(args.start + args.hours * 3600), int(time.time()))
    if args.end - args.start < BUSIEST * 60:
        parser.error(f"that's less than {BUSIEST} minutes of the past")
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    store = ClickHouseHttp(
        os.environ.get("CLICKHOUSE_URL", "http://127.0.0.1:8123"),
        os.environ.get("CLICKHOUSE_USER", "pmrt"),
        os.environ.get("CLICKHOUSE_PASSWORD", ""),
        timeout_s=900,  # some days of the top of the book are a billion rows
    )
    print(printed(report(http_get(args.prometheus), args.start, args.end, store)))
    return 0


def printed(found: dict[str, Any]) -> str:
    """As indented JSON, but with each list of numbers on a line of its own."""
    return re.sub(
        r"\[[^\[\]{}]+\]", lambda numbers: " ".join(numbers[0].split()), json.dumps(found, indent=2)
    )


if __name__ == "__main__":
    sys.exit(main())
