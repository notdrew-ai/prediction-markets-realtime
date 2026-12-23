"""Which threads used the CPU: read from /proc, on a stand-in for it."""

from __future__ import annotations

import importlib.util
import os
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / "infra/vm/profile.py"
TICKS = os.sysconf("SC_CLK_TCK")


def profile():
    spec = importlib.util.spec_from_file_location("host_profile", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def running(proc: Path, **threads: float) -> None:
    """Threads "id_name" of process 7, with the CPU seconds they've used so far."""
    for thread, seconds in threads.items():
        tid, name = thread[1:].split("_", 1)
        task = proc / "7/task" / tid
        task.mkdir(parents=True, exist_ok=True)
        user, kernel = int(seconds * TICKS) - 3, 3
        after_the_name = ["S", *["0"] * 10, str(user), str(kernel), *["0"] * 37]
        (task / "stat").write_text(f"{tid} ({name}) {' '.join(after_the_name)}\n")


def test_threads_of_one_name_count_together_and_idle_ones_are_left_out(tmp_path):
    host = profile()
    running(
        tmp_path, **{"t7_python": 100.0, "t8_rdk:broker1": 50.0, "t9_rdk:broker1": 1.0, "t10_rdk:main": 2.0}
    )
    before = host.threads("7", tmp_path)
    # one ended meanwhile, and one began
    (tmp_path / "7/task/9/stat").unlink()
    running(
        tmp_path, **{"t7_python": 103.0, "t8_rdk:broker1": 59.0, "t11_rdk:broker1": 0.5, "t10_rdk:main": 2.0}
    )
    after = host.threads("7", tmp_path)
    assert host.by_thread(before, after, took=10.0) == [("rdk:broker1", 0.95), ("python", 0.3)]


def test_a_name_with_spaces_and_brackets_is_read_whole(tmp_path):
    running(tmp_path, **{"t7_tokio (io) 1": 2.0})
    assert profile().threads("7", tmp_path) == {("tokio (io) 1", "7"): 2.0}
