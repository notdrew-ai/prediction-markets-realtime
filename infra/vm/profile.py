#!/usr/bin/env python3
"""Where one of the services spends its time, while it runs on the server.

    python3 infra/vm/profile.py capture [seconds]

py-spy looks at the service's Python 100 times a second, without pausing it, from a
throwaway container that can see that service's processes. Prints how much CPU each frame,
record or row cost over the same time (from the service's own metrics), and which threads used
it: py-spy only sees Python, and the Kafka client works in threads of its own. Then the
functions and lines most often running. Names and shares only: the Server workflow's log is
public.
"""

from __future__ import annotations

import collections
import os
import re
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

PY_SPY = "py-spy==0.4.4"
RATE = 100  # looks a second
SERVICES = {  # a service's metrics port on the server, and what it counts
    "capture": (9108, "pmrt_capture_frames_total", "frame"),
    "capture-lane1": (9118, "pmrt_capture_frames_total", "frame"),
    "normalizer": (9109, "pmrt_normalizer_records_total", "record"),
    "normalizer-lane1": (9119, "pmrt_normalizer_records_total", "record"),
    "sink": (9110, "pmrt_sink_rows_total", "row"),
}


def run(*command: str) -> str:
    done = subprocess.run(command, check=True, stdout=subprocess.PIPE, text=True)  # noqa: S603 (ours)
    return done.stdout.strip()


def counters(port: int, counted: str) -> tuple[float, float]:
    """CPU seconds used and things counted so far, from the service's metrics page."""
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=10) as response:
        page = response.read().decode()
    totals: collections.Counter[str] = collections.Counter()
    for line in page.splitlines():
        if not line.startswith("#"):
            name, value = re.split(r"[ {]", line, maxsplit=1)[0], line.rsplit(" ", 1)[1]
            totals[name] += float(value)
    return totals["process_cpu_seconds_total"], totals[counted]


def threads(pid: str, proc: Path = Path("/proc")) -> dict[tuple[str, str], float]:
    """CPU seconds used so far by each thread of a process: (its name, its id) -> seconds."""
    used = {}
    for stat in (proc / pid / "task").glob("*/stat"):
        try:
            line = stat.read_text()
        except OSError:  # it ended just now
            continue
        name, numbers = line[line.index("(") + 1 : line.rindex(")")], line[line.rindex(")") + 2 :].split()
        used[name, stat.parent.name] = (int(numbers[11]) + int(numbers[12])) / os.sysconf("SC_CLK_TCK")
    return used


def by_thread(
    before: dict[tuple[str, str], float], after: dict[tuple[str, str], float], took: float
) -> list[tuple[str, float]]:
    """The cores each kind of thread used, by name, the most first."""
    cores: collections.Counter[str] = collections.Counter()
    for thread, seconds in after.items():
        cores[thread[0]] += (seconds - before.get(thread, 0.0)) / took
    return [(name, round(used, 3)) for name, used in cores.most_common() if used >= 0.005]


def shares(stacks: str) -> tuple[int, list[tuple[str, float]], list[tuple[str, float]]]:
    """How many looks found the service busy, then its functions and its lines, each with
    the share of those looks that found it running (itself, not what it called)."""
    functions: collections.Counter[str] = collections.Counter()
    lines: collections.Counter[str] = collections.Counter()
    for stack in stacks.splitlines():
        frames, _, count = stack.rpartition(" ")
        if frames and count.isdigit():
            running = frames.rsplit(";", 1)[-1]
            lines[running] += int(count)
            functions[re.sub(r":\d+\)$", ")", running)] += int(count)
    total = sum(lines.values())
    ranked = [[(name, n / total) for name, n in c.most_common()] for c in (functions, lines)]
    return total, ranked[0], ranked[1]


def main() -> int:
    service = sys.argv[1] if len(sys.argv) > 1 else ""
    seconds = int(sys.argv[2]) if len(sys.argv) > 2 else 30
    if service not in SERVICES or not 1 <= seconds <= 300:
        print(f"usage: profile.py {'|'.join(SERVICES)} [seconds, 30 by default]")
        return 2
    port, counted, thing = SERVICES[service]
    container = run("docker", "compose", "--profile", "lanes", "ps", "-q", service)
    if not container:
        print(f"{service} isn't running")
        return 1
    image = run("docker", "inspect", "-f", "{{.Image}}", container)
    look = (
        f"uv tool run --quiet --from {PY_SPY} py-spy record --pid 1 --nonblocking --rate {RATE} "
        f"--duration {seconds} --format raw --output /tmp/stacks >/dev/null 2>&1; cat /tmp/stacks"
    )
    pid = run("docker", "inspect", "-f", "{{.State.Pid}}", container)
    threads_before = threads(pid)
    started, (cpu, count) = time.monotonic(), counters(port, counted)
    stacks = run(
        *("docker", "run", "--rm", "--pid", f"container:{container}", "--cap-add", "SYS_PTRACE"),
        *("--user", "root", "--entrypoint", "sh", image, "-c", look),
    )
    took, (cpu_after, count_after) = time.monotonic() - started, counters(port, counted)
    used, done = cpu_after - cpu, count_after - count
    print(f"{service}: {done / took:,.0f} {thing}s a second with {used / took:.2f} CPU cores")
    if done:
        print(f"{used / done * 1e6:.0f} us of CPU a {thing}")
    named = [f"{name} {cores:.2f}" for name, cores in by_thread(threads_before, threads(pid), took)]
    print(f"Cores by thread: {', '.join(named) or 'none of them used any'}")
    total, functions, lines = shares(stacks)
    if not total:
        print("py-spy saw nothing running")
        return 1
    print(f"Busy in {total} of {seconds * RATE} looks. Running most often:")
    for name, ranked in (("functions", functions[:20]), ("lines", lines[:30])):
        print(f"-- {name}")
        for what, share in ranked:
            print(f"{share * 100:5.1f}%  {what}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
