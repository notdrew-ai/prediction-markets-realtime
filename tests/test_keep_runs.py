"""What the runs behind the docs' numbers printed: every one of them kept (ADR 0030)."""

import importlib.util
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
_spec = importlib.util.spec_from_file_location("keep_runs", ROOT / "scripts/keep_runs.py")
keep_runs = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(keep_runs)

LOG = """\ufeff2026-12-24T16:40:17.1Z Current runner version: '2.335.0'
2026-12-24T16:40:18.3Z ##[group]Run actions/checkout@3d3c42e5
2026-12-24T16:40:18.3Z ##[endgroup]
2026-12-24T16:40:18.4Z Syncing repository
2026-12-24T16:40:19.0Z ##[group]Run docker compose up -d --wait
2026-12-24T16:40:19.0Z \x1b[36;1mdocker compose up -d --wait\x1b[0m
2026-12-24T16:40:19.0Z env:
2026-12-24T16:40:19.0Z   LANES: 2
2026-12-24T16:40:19.0Z ##[endgroup]
2026-12-24T16:40:20.0Z #18 DONE 7.1s
2026-12-24T16:40:20.0Z  Image clickhouse/clickhouse-server:26.8 Pulling
2026-12-24T16:40:20.0Z  50c852c6b778 Downloading 1.049MB
2026-12-24T16:40:21.0Z  Container pmrt-sink-1 Started
2026-12-24T16:40:22.0Z ##[group]Run scripts/chaos.sh
2026-12-24T16:40:22.0Z ##[endgroup]
2026-12-24T16:40:23.0Z Resolved 45 packages in 2ms
2026-12-24T16:40:23.0Z  + orjson==3.13.0
2026-12-24T16:40:23.0Z Resolved markets: 12
2026-12-24T16:40:23.0Z kill -9 sink, back in 15 s
2026-12-24T16:40:24.0Z
2026-12-24T16:40:24.0Z {"dead_letters":0}
2026-12-24T16:40:25.0Z
2026-12-24T16:40:26.0Z Post job cleanup.
2026-12-24T16:40:26.0Z Cleaning up orphan processes
"""


def step(name: str, conclusion: str = "success") -> dict:
    return {"name": name, "conclusion": conclusion}


def job(*steps: dict) -> dict:
    return {
        "name": "chaos",
        "started_at": "2026-12-24T16:40:16Z",
        "completed_at": "2026-12-24T17:09:21Z",
        "steps": [step("Set up job"), *steps, step("Post Run actions/checkout"), step("Complete job")],
    }


RUN = {
    "id": 51626807520,
    "name": "Chaos test",
    "head_sha": "8418c32e6c65f13dda0bb15c07167625f14f91a8",
    "head_branch": "main",
    "conclusion": "failure",
}
STEPS = (step("Run actions/checkout"), step("Services"), step("Logs", "skipped"), step("Break it", "failure"))


def test_a_page_says_what_ran_and_what_it_printed() -> None:
    page = keep_runs.page(RUN, [(job(*STEPS), LOG)])
    assert "actions/runs/51626807520), until GitHub deletes it (2027-03-24)" in page
    assert "- **When:** 2026-12-24 16:40 UTC, 29 minutes" in page
    assert "/tree/8418c32e6c65f13dda0bb15c07167625f14f91a8) on `main`" in page
    assert page.endswith(
        "\n## Services: success\n"
        "\n## Break it: failure\n"
        '\n```text\nResolved markets: 12\nkill -9 sink, back in 15 s\n\n{"dead_letters":0}\n```\n'
    )


def test_each_job_has_a_heading_if_there_are_more() -> None:
    page = keep_runs.page(RUN, [(job(*STEPS), LOG), (job(*STEPS) | {"name": "lanes"}, LOG)])
    assert "\n## chaos\n\n### Services: success\n" in page
    assert "\n## lanes\n\n### Services: success\n" in page


def test_a_job_whose_machine_was_lost_has_no_log() -> None:
    page = keep_runs.page(RUN, [(job(*STEPS), LOG), (job(*STEPS) | {"name": "lanes"}, None)])
    assert page.endswith("\n## lanes\n\nNo log: GitHub lost the machine that this job ran on.\n")


def test_a_step_that_is_missing_in_the_log_is_an_error() -> None:
    with pytest.raises(ValueError, match="4 steps ran, but the log shows 3"):
        keep_runs.page(RUN, [(job(*STEPS, step("Summary")), LOG)])


def test_long_json_is_folded_and_the_rest_is_left_as_it_is() -> None:
    long = "x" * 100
    assert keep_runs.readable('{"a": 1}') == ['{"a": 1}']
    assert keep_runs.readable("{" + long + long) == ["{" + long + long]
    assert keep_runs.readable('{"rows":{"tob":[1,2],"note":"' + long + '"},"ok":true}') == [
        "{",
        '  "rows": {',
        '    "tob": [1, 2],',
        f'    "note": "{long}"',
        "  },",
        '  "ok": true',
        "}",
    ]


def test_the_index_has_a_line_for_every_page() -> None:
    page = keep_runs.page(RUN, [(job(*STEPS), LOG)])
    assert keep_runs.index({RUN["id"]: page}).endswith(
        "\n| [51626807520](51626807520.md) | Chaos test | 2026-12-24 16:40 UTC, 29 minutes | failure |\n"
    )
    index = (ROOT / keep_runs.KEPT / "README.md").read_text(encoding="utf-8")
    assert index == keep_runs.index(keep_runs.kept())


def test_every_run_the_docs_link_to_is_kept() -> None:
    missing = sorted(keep_runs.linked() - keep_runs.kept().keys())
    assert not missing, f"keep them: uv run python scripts/keep_runs.py {' '.join(map(str, missing))}"


def test_the_docs_link_to_the_pages_because_the_runs_disappear() -> None:
    files = [file for pattern in keep_runs.DOCS for file in ROOT.glob(pattern) if file.suffix == ".md"]
    assert not [str(file.relative_to(ROOT)) for file in files if keep_runs.RUN_URL in file.read_text()]
