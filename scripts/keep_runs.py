"""Keep what the runs that the docs link to printed: GitHub deletes a public repo's runs after
90 days, logs and page alike.

    uv run python scripts/keep_runs.py                # every linked run that isn't kept yet
    uv run python scripts/keep_runs.py 51626807520    # this one, again if it's kept already

Writes measurements/runs/<id>.md: what ran, on which commit, how it ended, and what its steps
printed. Left out are the steps that only set the runner up, and Docker's progress. The docs link
to that page, and the page to the run. The README next to the pages lists them all. Reads the runs
with GitHub's own CLI, gh.
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

REPO = "notdrew-ai/prediction-markets-realtime"
ROOT = Path(__file__).resolve().parent.parent
KEPT = Path("measurements/runs")
DOCS = ("README.md", "infra/README.md", "docs/**/*.md", "measurements/*.json", "measurements/*.txt")
DAYS = 90  # the longest GitHub keeps a public repo's runs
WIDTH = 110  # of a line of JSON

RUN_URL = f"https://github.com/{REPO}/actions/runs/"
LINK = re.compile(rf"(?:{re.escape(RUN_URL)}|{KEPT.name}/)(\d+)")
STAMP = re.compile(r"^\d{4}-\d\d-\d\dT[\d:.]+Z ?")
COLOR = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
SETUP = re.compile(r"^(actions|astral-sh)/|^uv sync\b[^&|;]*$")  # commands of steps that only set up
PROGRESS = re.compile(
    r"^#\d+( |$)"  # Docker building an image
    r"|^ ?[0-9a-f]{12} [A-Z]"  # pulling one, layer by layer
    r"|^ ((Image|Container|Network|Volume) \S+ +[A-Z]\w+( \S+)?|\S+ +(Pulling|Pulled|Building|Built))$"
    r"|^ [+-] \S+==\S+|^ *(Downloading|Downloaded|Building|Built) \S+"  # uv installing packages
    r"|^(Using CPython|Creating virtual environment|(Prepared|Installed|Resolved|Audited) \d+ packages?) "
    r"|^Cleaning up orphan processes$"  # the runner itself, after a job without anything to clean up
)


def kept(root: Path = ROOT) -> dict[int, str]:
    """The pages there are, by run."""
    files = (root / KEPT).glob("[0-9]*.md")
    return {int(file.stem): file.read_text(encoding="utf-8") for file in sorted(files)}


def linked(root: Path = ROOT) -> set[int]:
    """The runs that the docs link to, by their page here or on GitHub."""
    files = (file for pattern in DOCS for file in root.glob(pattern))
    return {int(run) for file in files for run in LINK.findall(file.read_text(encoding="utf-8"))}


def steps(job: dict[str, Any], log: str) -> list[tuple[str, str, str, list[str]]]:
    """Each step that ran: its name, how it ended, its command, and what it printed. The log
    doesn't name the steps, but it starts each one with its command, in the same order."""
    ran = [
        step
        for step in job["steps"]
        if step["conclusion"] != "skipped"
        and step["name"] not in ("Set up job", "Complete job")
        and not step["name"].startswith("Post ")
    ]
    parts: list[tuple[str, list[str]]] = []
    header = False
    for raw in log.lstrip("\ufeff").splitlines():
        line = COLOR.sub("", STAMP.sub("", raw)).rstrip()
        if line.startswith("##[group]Run "):
            parts.append((line.removeprefix("##[group]Run "), []))
            header = True
        elif header:  # the command in full, its shell and its environment
            header = line != "##[endgroup]"
        elif parts and line != "Post job cleanup.":
            parts[-1][1].append(line)
        elif parts:
            break
    if len(ran) != len(parts):
        raise ValueError(f"{len(ran)} steps ran, but the log shows {len(parts)}")
    return [
        (step["name"], step["conclusion"], command, lines)
        for step, (command, lines) in zip(ran, parts, strict=True)
    ]


def readable(line: str) -> list[str]:
    """A long line of JSON over several lines, each as long as it may be."""
    if len(line) <= WIDTH or line[:1] not in "{[":
        return [line]
    try:
        return folded(json.loads(line))
    except json.JSONDecodeError:
        return [line]


def folded(value: Any, indent: str = "", key: str = "") -> list[str]:
    flat = json.dumps(value, ensure_ascii=False)
    if not isinstance(value, dict | list) or len(indent + key + flat) < WIDTH:
        return [indent + key + flat]
    inner = (
        [(f"{json.dumps(k)}: ", v) for k, v in value.items()]
        if isinstance(value, dict)
        else ([("", v) for v in value])
    )
    lines = []
    for n, (name, part) in enumerate(inner, start=1):
        lines += folded(part, indent + "  ", name)
        lines[-1] += "," * (n < len(inner))
    opens, closes = "{}" if isinstance(value, dict) else "[]"
    return [indent + key + opens, *lines, indent + closes]


def printed(lines: list[str]) -> list[str]:
    """The lines without progress, and without empty ones at either end."""
    left = [part for line in lines if not PROGRESS.match(line) for part in readable(line)]
    while left and not left[0]:
        left.pop(0)
    while left and not left[-1]:
        left.pop()
    return left


def page(run: dict[str, Any], jobs: list[tuple[dict[str, Any], str | None]]) -> str:
    started = min(datetime.fromisoformat(job["started_at"]) for job, _ in jobs)
    ended = max(datetime.fromisoformat(job["completed_at"]) for job, _ in jobs)
    minutes = max(1, round((ended - started).total_seconds() / 60))
    out = [
        f"# {run['name']}",
        "",
        f"- **Run:** [{run['id']}]({RUN_URL}{run['id']}), until GitHub deletes it"
        f" ({ended + timedelta(days=DAYS):%Y-%m-%d})",
        f"- **When:** {started:%Y-%m-%d %H:%M} UTC, {minutes} minute{'s' * (minutes > 1)}",
        f"- **Code:** [`{run['head_sha'][:7]}`](https://github.com/{REPO}/tree/{run['head_sha']})"
        f" on `{run['head_branch']}`",
        f"- **Result:** {run['conclusion']}",
        "",
        "What its steps printed, without setting up the runner and Docker's progress"
        " ([keep_runs.py](../../scripts/keep_runs.py)).",
    ]
    for job, log in jobs:
        if len(jobs) > 1:
            out += ["", f"## {job['name']}"]
        if log is None:
            out += ["", "No log: GitHub lost the machine that this job ran on."]
            continue
        for name, conclusion, command, lines in steps(job, log):
            if SETUP.match(command):
                continue
            left = printed(lines)
            out += ["", f"{'#' * (2 + (len(jobs) > 1))} {name}: {conclusion}"]
            if left:
                out += ["", "```text", *left, "```"]
    return "\n".join(out) + "\n"


def index(pages: dict[int, str]) -> str:
    """One line for each page, from its first lines."""

    def said(text: str, name: str) -> str:
        return re.search(rf"^- \*\*{name}:\*\* (.+)$", text, re.MULTILINE)[1]

    rows = [
        f"| [{run}]({run}.md) | {text.splitlines()[0].removeprefix('# ')} | {said(text, 'When')} |"
        f" {said(text, 'Result')} |"
        for run, text in sorted(pages.items())
    ]
    return "\n".join(
        [
            "# The runs behind the numbers",
            "",
            "What each run that the docs link to printed"
            " ([ADR 0030](../../docs/adr/0030-what-a-run-printed.md)).",
            "",
            "| Run | What | When | Result |",
            "| --- | --- | --- | --- |",
            *rows,
            "",
        ]
    )


def github(path: str) -> str:
    asked = ["gh", "api", f"repos/{REPO}/actions/{path}"]
    return subprocess.run(asked, check=True, capture_output=True, encoding="utf-8").stdout  # noqa: S603


def log_of(job: dict[str, Any]) -> str | None:
    """What a job printed. A job whose machine was lost has no log, and failed."""
    try:
        return github(f"jobs/{job['id']}/logs")
    except subprocess.CalledProcessError:
        if job["conclusion"] != "failure":
            raise
        return None


def keep(run_id: int, root: Path = ROOT) -> Path:
    run = json.loads(github(f"runs/{run_id}"))
    if run["status"] != "completed":
        raise ValueError(f"run {run_id} is still {run['status']}")
    jobs = json.loads(github(f"runs/{run_id}/jobs?per_page=100"))["jobs"]
    file = root / KEPT / f"{run_id}.md"
    file.parent.mkdir(exist_ok=True)
    file.write_text(page(run, [(job, log_of(job)) for job in jobs]), encoding="utf-8")
    return file


def main(argv: list[str]) -> int:
    for run_id in [int(arg) for arg in argv] or sorted(linked() - kept().keys()):
        print(keep(run_id).relative_to(ROOT))
    (ROOT / KEPT / "README.md").write_text(index(kept()), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
