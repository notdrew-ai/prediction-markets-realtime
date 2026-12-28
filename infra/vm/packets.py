#!/usr/bin/env python3
"""Where do packets get lost on the way to capture? What the server's kernel counts, step by step.

    python3 infra/vm/packets.py [seconds]

Capture sees how many packets come after a hole (ADR 0022), but not why there is one. On its way in, a
packet passes the network card, the kernel's queue behind it (one per CPU) and TCP, and each of them
counts what it drops. A packet that none of them dropped was lost before it reached this server, or was
only overtaken by the ones behind it. If it's overtaken for long, Polymarket's side sends it again and
it comes twice, which TCP counts too.

A missing packet holds up everything behind it on its own connection, and only there. So it also shows
how evenly the connections share the frames. At the end come the last hours, one row for each half hour,
to compare before and after a change, or one evening with another.

Prints no address: the Server workflow's log is public.
"""

from __future__ import annotations

import json
import re
import statistics
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

CAPTURES = ("capture", "capture-lane1")
DROPPED = ("TCPRcvQDrop", "TCPOFODrop", "TCPBacklogDrop", "RcvPruned", "OfoPruned")  # for lack of room
TWICE = ("TCPDSACKOldSent", "TCPDSACKOfoSent")
SETTINGS = ("net.core.netdev_max_backlog", "net.core.netdev_budget", "net.ipv4.tcp_rmem")
BY_CONNECTION = "rate(pmrt_capture_frames_total[1h])"
HALF_HOURS = 60  # rows, so the evening before is in it too
LATE = "pmrt_normalizer_source_lag_seconds"  # from Polymarket's time on an update to capture
BEHIND = "pmrt_normalizer_receive_to_processed_seconds"  # and from there through the normalizer
COLUMNS = {
    "frames/s": ("sum(rate(pmrt_capture_frames_total[30m]))", ",.0f"),
    "cores given": ("sum(rate(node_cpu_seconds_total[30m]))", ".1f"),
    "after a hole": (
        "sum(rate(pmrt_capture_packets_out_of_order_total[30m]))"
        " / sum(rate(pmrt_capture_packets_total[30m]))",
        ".1%",
    ),
    "over 1 s late": (
        f'1 - sum(rate({LATE}_bucket{{le=~"1|1.0"}}[30m])) / sum(rate({LATE}_count[30m]))',
        ".1%",
    ),
    "p99 behind, s": (
        f"max(histogram_quantile(0.99, sum by (lane, le) (rate({BEHIND}_bucket[30m]))))",
        ".1f",
    ),
    "kernel dropped": ("sum(increase(node_softnet_dropped_total[30m]))", ",.0f"),
}


def run(*command: str) -> str:
    done = subprocess.run(command, check=True, stdout=subprocess.PIPE, text=True)  # noqa: S603 (ours)
    return done.stdout


def way_out(routes: str) -> str:
    """The card behind the default route, from /proc/net/route."""
    rows = [line.split() for line in routes.splitlines()[1:]]
    return next(row[0] for row in rows if row[1] == "00000000")


def cpus(softnet: str) -> list[tuple[int, int, int]]:
    """Per CPU, from /proc/net/softnet_stat: packets handled, dropped because the queue was full, and
    the times the kernel had to stop with packets left."""
    return [tuple(int(n, 16) for n in line.split()[:3]) for line in softnet.splitlines()]


def tcp(tables: str) -> dict[str, int]:
    """/proc/net/snmp and /proc/net/netstat: a line of names, then a line of numbers."""
    counted: dict[str, int] = {}
    lines = tables.splitlines()
    for names, numbers in zip(lines[::2], lines[1::2], strict=True):
        counted |= dict(zip(names.split()[1:], map(int, numbers.split()[1:]), strict=True))
    return counted


def ring(ethtool: str) -> str:
    """How many packets the card can hold until the kernel takes them, from `ethtool -g`."""
    most, now = re.findall(r"^RX:\s*(\S+)", ethtool, re.MULTILINE)
    return f"room for {now} packets" + (f", up to {most}" if most != now else ", its most")


def interrupt(interrupts: str, device: str) -> str:
    """The number of the interrupt with which a virtio card says that packets are here."""
    rows = [line.split() for line in interrupts.splitlines()]
    return next(row[0].rstrip(":") for row in rows if row and row[-1] == f"{device}-input.0")


def taken_in_by(card: str) -> str:
    """The CPU that empties the card."""
    try:
        device = Path(f"/sys/class/net/{card}/device").resolve().name
        number = interrupt(Path("/proc/interrupts").read_text(), device)
        return "CPU " + Path(f"/proc/irq/{number}/effective_affinity_list").read_text().strip()
    except (OSError, StopIteration):
        return "no CPU in particular, as far as this card says,"


def look(card: str, captures: list[str]) -> dict[str, dict[str, int]]:
    """Every counter once, by step."""
    counters = Path(f"/sys/class/net/{card}/statistics")
    seen = {
        "card": {
            name: int((counters / name).read_text())
            for name in ("rx_packets", "rx_bytes", "rx_dropped", "rx_missed_errors", "rx_fifo_errors")
        }
    }
    for cpu, (handled, dropped, stopped) in enumerate(cpus(Path("/proc/net/softnet_stat").read_text())):
        seen[f"CPU {cpu}"] = {"handled": handled, "dropped": dropped, "stopped": stopped}
    for service in captures:
        files = ("/proc/net/snmp", "/proc/net/netstat")
        lanes = ("docker", "compose", "--profile", "lanes")
        seen[service] = tcp(run(*lanes, "exec", "-T", service, "cat", *files))
    return seen


def describe(seen: dict[str, dict[str, int]]) -> list[str]:
    lines = []
    for step, n in seen.items():
        if step == "card":
            lost = n["rx_dropped"] + n["rx_missed_errors"] + n["rx_fifo_errors"]
            lines.append(f"  the card: {n['rx_packets']:,} packets, {lost:,} dropped")
        elif step.startswith("CPU"):
            lines.append(
                f"  the kernel's queue, {step}: {n['handled']:,} packets, {n['dropped']:,} dropped, "
                f"stopped early {n['stopped']:,} times"
            )
        else:
            packets, holes = n["InSegs"], n["TCPOFOQueue"]
            twice, dropped = (sum(n.get(name, 0) for name in names) for names in (TWICE, DROPPED))
            lines.append(
                f"  TCP in {step}: {packets:,} packets, {holes:,} after a hole "
                f"({holes / max(packets, 1):.2%}), {twice:,} came twice, {dropped:,} dropped"
            )
    return lines


def ask(what: str, **question: object) -> list[dict]:
    """What Prometheus answers, a series at a time."""
    url = f"http://127.0.0.1:9090/api/v1/{what}?{urllib.parse.urlencode(question)}"
    with urllib.request.urlopen(url, timeout=30) as answer:
        return json.load(answer)["data"]["result"]


def shared(frames: list[float]) -> str:
    """How evenly the connections share the frames, from how many a second each one gets."""
    most = ", ".join(f"{n:,.0f}" for n in sorted(frames, reverse=True)[:5])
    return (
        f"{len(frames)} connections got {sum(frames):,.0f} frames a second in the last hour. "
        f"The busiest: {most}. The one in the middle: {statistics.median(frames):,.0f}"
    )


def rows(columns: dict[str, dict[int, float]], start: int, step: int, count: int) -> list[str]:
    """One line for each step: when it began, then each column's number at its end."""
    lines = ["  from (UTC)   " + "".join(f"{name:>16}" for name in columns)]
    for begin in range(start, start + count * step, step):
        cells = [
            format(values[begin + step], COLUMNS[name][1]) if begin + step in values else "-"
            for name, values in columns.items()
        ]
        if set(cells) != {"-"}:
            lines.append(
                f"  {time.strftime('%m-%d %H:%M', time.gmtime(begin))}  " + "".join(f"{c:>16}" for c in cells)
            )
    return lines


def last_hours() -> list[str]:
    step = 1800
    end = int(time.time()) // step * step
    start = end - HALF_HOURS * step
    columns = {}
    for name, (promql, _) in COLUMNS.items():
        series = ask("query_range", query=promql, start=start, end=end, step=step)
        columns[name] = {int(at): float(value) for s in series for at, value in s["values"] if value != "NaN"}
    return rows(columns, start, step, HALF_HOURS)


def main() -> int:
    seconds = int(sys.argv[1]) if len(sys.argv) > 1 else 20
    card = way_out(Path("/proc/net/route").read_text())
    queues = len(list(Path(f"/sys/class/net/{card}/queues").glob("rx-*")))
    driver = Path(f"/sys/class/net/{card}/device/driver").resolve().name
    try:
        holds = ring(run("ethtool", "-g", card))
    except (OSError, ValueError, subprocess.CalledProcessError):
        holds = "ethtool doesn't say how much room"
    print(f"The card: {driver}, {queues} queues in, each with {holds}. {taken_in_by(card)} takes packets in")
    for name in SETTINGS:
        print(f"{name} = {' '.join(Path('/proc/sys', *name.split('.')).read_text().split())}")

    try:
        print(shared([float(series["value"][1]) for series in ask("query", query=BY_CONNECTION)]))
    except (OSError, ValueError):
        print("Prometheus doesn't answer, so nothing about the connections")

    running = run("docker", "compose", "--profile", "lanes", "ps", "--services", "--status", "running")
    captures = [service for service in CAPTURES if service in running.split()]
    first = look(card, captures)
    print("Since each of them started:")
    print(*describe(first), sep="\n")
    time.sleep(seconds)
    second = look(card, captures)
    print(f"In {seconds} seconds just now:")
    print(*describe({s: {k: v - first[s][k] for k, v in n.items()} for s, n in second.items()}), sep="\n")
    try:
        table = last_hours()
    except (OSError, ValueError):
        return 0  # it said so above
    print("Every half hour:")
    print(*table, sep="\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
