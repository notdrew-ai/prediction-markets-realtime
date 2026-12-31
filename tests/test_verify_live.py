"""The daily check: which window, what counts as a row of it, and what its results add up to."""

from __future__ import annotations

import gzip
import threading
from datetime import UTC, datetime

import pytest

from pmrt import verify_live
from pmrt.normalize import checkpoint
from pmrt.normalize.derived import SCALE, session_gap, trade
from pmrt.verify_live import DAY, HOUR, Results, Rows, Service, daily_start, due


def at(text):
    return int(datetime.strptime(text, "%Y-%m-%d %H:%M").replace(tzinfo=UTC).timestamp())


def test_the_first_checkpoint_of_every_half_hour_is_held_on_to(tmp_path):
    path, start = tmp_path / "normalizer.ckpt.json.gz", at("2027-01-08 00:00")
    for minute in range(0, 8 * 60, 5):
        checkpoint.write(path, b"%d" % minute)
        checkpoint.keep(path, start + 60 * minute)
    kept = sorted(int(file.name.split(".")[0]) for file in (tmp_path / checkpoint.OLDER).iterdir())
    # the first after 10 and 40 past, and none from before the raw topic begins
    assert [(when - start) // 60 for when in kept] == [*range(130, 8 * 60, 30)]

    older = checkpoint.newest_before(path, start + 60 * 299)
    assert older.name == f"{start + 60 * 280}.json.gz"
    assert gzip.decompress(older.read_bytes()) == b"280"  # as it was: each later save made a new file
    assert gzip.decompress(path.read_bytes()) == b"475"
    assert checkpoint.newest_before(path, start) is None


def test_the_daily_window_has_the_top_of_an_hour_and_is_over():
    assert daily_start(at("2027-01-08 08:20")) == at("2027-01-08 06:55")
    assert daily_start(at("2027-01-08 07:40")) == at("2027-01-08 06:55")  # it ended at 07:30, and 10 minutes
    assert daily_start(at("2027-01-08 07:39")) == at("2027-01-08 05:55")


def test_a_row_counts_once_in_the_window_it_is_from():
    rows = Rows(1_000, 2_000)

    def put(ts, position, asset="a"):
        event = {"asset_id": asset, "market": "m", "side": "BUY"}
        rows("trade", trade(event, SCALE // 2, 1.0, ts, position))

    put(999, "s:1/0")
    put(1_000, "s:2/0")
    put(1_999, "s:3/0")
    put(1_999, "s:3/0")  # again, as after a restart
    put(2_000, "s:4/0")
    put(None, "s:5/0")
    rows("gap", session_gap("c0", 900 * 10**6, 1_500 * 10**6, "1006"))  # it ended in the window
    rows("gap", session_gap("c1", 1_500 * 10**6, 2_500 * 10**6, "1006"))
    for listed_ts in (999, 1_500):
        rows("outcome", {"asset_id": f"listed at {listed_ts}", "listed_ts": listed_ts})
    rows("lifecycle", {"id": "closed long ago", "ts": 5})
    rows("lifecycle", {"id": "closed", "ts": 1_200})
    found = {table: seen["rows"] for table, seen in rows.tables().items() if seen["rows"]}
    assert found == {"pm.trades": 2, "pm.gaps": 1}
    assert rows.there == {"pm.outcomes": {"listed at 1500"}, "pm.lifecycle": {"closed"}}


def result(start, ok=True, daily=True, missing=0):
    tables = {"pm.tob": {"implied": 10, "stored": 10 - (not ok), "same": ok}}
    found = {"start": start, "minutes": 35, "finished": start + 2 * HOUR, "seconds": 60, "records": 5}
    found |= {"missing": missing, "ok": ok and not missing}
    return found | {"tables": tables} | ({"daily": True} if daily else {})


def test_one_check_a_day_is_due_and_it_stays_due_until_one_is_done(tmp_path):
    now = [at("2027-01-07 18:00")]
    results = Results(tmp_path / "checks.jsonl", clock=lambda: now[0])
    assert not due(at("2027-01-07 18:00"), results)  # not at once: at the feed's quiet hours
    assert not due(at("2027-01-08 08:19"), results)
    assert due(at("2027-01-08 08:20"), results)
    results.add(result(at("2027-01-08 04:55"), daily=False))
    assert due(at("2027-01-08 08:20"), results)  # one by hand isn't it
    results.add(result(at("2027-01-08 06:55")))
    assert not due(at("2027-01-09 08:19"), results) and due(at("2027-01-09 08:20"), results)


def test_days_in_a_row_end_at_a_difference_or_a_day_without_a_check(tmp_path):
    results, first = Results(tmp_path / "checks.jsonl"), at("2027-01-06 06:55")
    assert results.in_a_row() == 0
    for day in range(3):
        results.add(result(first + day * DAY))
    results.add(
        result(first + 2 * DAY + 3 * HOUR, ok=False, daily=False)
    )  # by hand: it has a line of its own
    assert results.in_a_row() == 3
    results.add(result(first + 4 * DAY))  # nothing on the fourth day
    assert results.in_a_row() == 1
    results.add(result(first + 5 * DAY, ok=False))
    assert results.in_a_row() == 0
    lines = results.lines()
    assert lines[1] == "2027-01-06 06:55 UTC, 35 minutes: 10 rows, no difference"
    assert lines[4].endswith("(by hand): 10 rows, DIFFERENT in tob")
    assert lines[-1] == "Days in a row without a difference: 0"


def test_a_day_with_records_that_never_arrived_isnt_clean_even_if_the_store_has_all_the_rest(tmp_path):
    results, first = Results(tmp_path / "checks.jsonl"), at("2027-01-06 06:55")
    old = result(first)
    del old["missing"]  # from before they were counted
    for one in (old, result(first + DAY, missing=1_234), result(first + 2 * DAY, ok=False, missing=5)):
        results.add(one)
    assert results.in_a_row() == 0
    lines = results.lines()
    assert lines[1].endswith("10 rows, no difference")
    assert lines[2].endswith("10 rows, 1,234 RECORDS NEVER ARRIVED")
    assert lines[3].endswith("10 rows, DIFFERENT in tob and 5 RECORDS NEVER ARRIVED")
    assert verify_live.printed(result(first, missing=1_234))[-2:] == [
        "No difference.",
        "Records that capture sent and that never arrived, by their numbers: 1,234",
    ]


def test_the_service_has_a_process_of_its_own_do_it(tmp_path, monkeypatch):
    now, started = [at("2027-01-08 08:20")], []
    results = Results(tmp_path / "checks.jsonl", clock=lambda: now[0] - DAY)
    service, stop = Service(results, clock=lambda: now[0]), threading.Event()

    class Child:
        works = False

        def __init__(self, command):
            started.append(command[-3:])
            if self.works:
                results.add(result(at("2027-01-08 06:55"), ok=False))

        def poll(self):
            return 0

    monkeypatch.setattr(verify_live.subprocess, "Popen", Child)
    metrics = lambda: {m.name: m.samples[0].value for m in service.collect()}  # noqa: E731
    assert metrics()["pmrt_verify_finished_timestamp_seconds"] == now[0] - DAY  # none yet: since it began
    service.step(stop)
    service.step(stop)
    assert started == [["--start", "2027-01-08T06:55Z", "--daily"]]  # it couldn't: not again at once
    now[0] += verify_live.RETRY_S
    Child.works = True
    service.step(stop)
    service.step(stop)
    assert len(started) == 2
    assert metrics() == {
        "pmrt_verify_finished_timestamp_seconds": at("2027-01-08 08:55"),
        "pmrt_verify_tables_different": 1,
        "pmrt_verify_days_in_a_row": 0,
    }


def test_a_window_that_cannot_be_checked_says_why(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("VERIFY_RESULTS", str(tmp_path / "checks.jsonl"))
    monkeypatch.setenv("CLICKHOUSE_PASSWORD", "x")
    monkeypatch.setattr(verify_live, "CHECKPOINTS", tmp_path)
    assert verify_live.main(["--start", "2099-01-08T06:55Z"]) == 2
    assert "over 10 minutes after 2099-01-08 07:30" in capsys.readouterr().out
    assert verify_live.main(["--last"]) == 0
    with pytest.raises(verify_live.CheckError, match="lane 0 has no checkpoint from before 2027-01-08 06:55"):
        monkeypatch.setattr(verify_live.time, "time", lambda: at("2027-01-08 08:20"))
        verify_live.check("", None, at("2027-01-08 06:55"), checkpoints=tmp_path)
