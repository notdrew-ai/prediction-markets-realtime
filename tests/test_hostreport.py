"""The host report's arithmetic, on a stand-in for Prometheus."""

from __future__ import annotations

import json

import pytest

from pmrt import hostreport

START = 1_798_000_080  # 04:28 UTC
LANE = "sum by (lane) (rate(pmrt_capture_frames_total[1m]))"


def answers(**series):
    """A Prometheus that knows ``series``: a text in the query -> its metrics and values."""

    def get(path, params):
        found = [rows for text, rows in series.items() if text in params["query"]]
        if not found:
            return []
        if path == "query":
            return [{"metric": m, "value": [params["time"], str(v[-1])]} for m, v in found[0]]
        times = range(params["start"], params["end"] + 1, params["step"])
        return [
            {"metric": m, "values": [[t, str(x)] for t, x in zip(times, v, strict=False)]}
            for m, v in found[0]
        ]

    return get


def test_spread_names_the_busiest_minute():
    values = {START + 60 * i: v for i, v in enumerate([10.0, 30.0, 20.0, 100.0])}
    assert hostreport.spread(values) == {
        "mean": 40,
        "p50": 30,
        "p95": 100,
        "max": 100,
        "max_at": "2026-12-23T04:31Z",
    }
    assert hostreport.spread({}) == {}


def test_the_busiest_stretch_is_the_one_with_the_most_frames():
    values = {60 * i: 1.0 + (10.0 if 20 <= i < 25 else 0.0) for i in range(60)}
    assert hostreport.busiest(values, 5) == (20 * 60, 24 * 60)
    assert hostreport.busiest(values, 61) is None


def test_cpu_per_frame_is_from_the_busiest_minutes_and_each_lanes_own_frames():
    n = 61
    quiet_then_busy = lambda low, high: [low] * 40 + [high] * (n - 40)  # noqa: E731
    report = hostreport.report(
        answers(
            pmrt_capture_frames_total=[
                ({"lane": "0"}, quiet_then_busy(1000, 4000)),
                ({"lane": "1"}, quiet_then_busy(1000, 2000)),
            ],
            **{
                "pmrt:process_cpu:cores": [
                    ({"job": "capture", "lane": "0"}, quiet_then_busy(0.1, 0.4)),
                    ({"job": "capture", "lane": "1"}, quiet_then_busy(0.1, 0.3)),
                    ({"job": "sink"}, quiet_then_busy(0.1, 0.2)),
                ],
                "receive_to_processed_seconds_bucket[900s]": [({"lane": "0"}, [0.9]), ({"lane": "1"}, [1.2])],
                "receive_to_delivered_seconds_bucket[900s]": [({"lane": "0"}, [3.1]), ({"lane": "1"}, [3.4])],
            },
        ),
        START,
        START + 3600,
    )
    peak = report["busiest_15_minutes"]
    assert peak["from"] == "2026-12-23T05:08Z"  # the first 15 minutes with all the frames
    assert peak["frames_a_second"] == {"all": 6000, "lane 0": 4000, "lane 1": 2000}
    assert peak["cpu_us_a_frame"] == {"capture 0": 100, "capture 1": 150}  # the sink has no lane
    behind = peak["seconds_after_capture_received_it_p99"]
    assert behind["processed_by_the_normalizer"] == {"lane 0": 0.9, "lane 1": 1.2}
    assert behind["with_all_its_rows_in_the_broker"] == {"lane 0": 3.1, "lane 1": 3.4}
    assert report["frames_a_second"]["all"]["max"] == 6000
    assert report["cores"]["sink"]["max"] == 0.2


def test_cpu_and_delay_by_load_are_the_usual_minutes_of_each_lane():
    n = 61
    report = hostreport.report(
        answers(
            pmrt_capture_frames_total=[
                ({"lane": "0"}, [4100.0] * 40 + [6900.0] * 18 + [2000.0] * 3),
                ({"lane": "1"}, [3000.0] * n),
            ],
            **{
                "pmrt:process_cpu:cores": [
                    ({"job": "capture", "lane": "0"}, [0.4] * 40 + [0.6] * 18 + [0.2] * 3),
                    # a restart in two of the minutes
                    ({"job": "normalizer", "lane": "0"}, [0.5] * 38 + [3.0] * 2 + [0.8] * 18 + [0.2] * 3),
                ],
                "receive_to_processed_seconds_bucket[1m]": [({"lane": "0"}, [0.5] * 40 + [2.5] * 21)],
                'mode!="idle"': [({}, [2.0] * 40 + [3.0] * 21)],
            },
        ),
        START,
        START + 3600,
    )
    by_load = report["the_usual_minute_by_load"]
    assert by_load["lane 0"] == {  # and nothing about the three minutes at 2,000
        "4000-5000 a second": {
            "minutes": 40,
            "capture, cores": 0.4,
            "normalizer, cores": 0.5,
            "seconds behind, p99": 0.5,
        },
        "6000-7000 a second": {
            "minutes": 18,
            "capture, cores": 0.6,
            "normalizer, cores": 0.8,
            "seconds behind, p99": 2.5,
        },
    }
    assert by_load["lane 1"] == {"3000-4000 a second": {"minutes": 61}}
    assert by_load["host"] == {
        "7000-8000 a second": {"minutes": 40, "cores busy": 2.0},
        "9000-10000 a second": {"minutes": 18, "cores busy": 3.0},
    }


def test_how_fast_the_broker_and_the_disk_answered():
    n = 61
    slow_at = lambda usual, bad: [usual] * 40 + [bad] + [usual] * (n - 41)  # noqa: E731
    report = hostreport.report(
        answers(
            **{
                "redpanda_kafka_request_latency_seconds_count": [({}, slow_at(120.0, 300.0))],
                'latency_seconds_bucket{redpanda_request="produce"}[5m]': [({}, slow_at(0.1, 2.9))],
                'latency_seconds_bucket{redpanda_request="produce"}[3600s]': [({}, [0.0612])],
                "node_disk_flush_requests_time_seconds_total": [({}, slow_at(4.0, 90.5))],
                "node_disk_flush_requests_total": [({}, slow_at(200.0, 450.0))],
                "node_pressure_io_waiting_seconds_total": [({}, slow_at(0.05, 0.6))],
            }
        ),
        START,
        START + 3600,
    )
    broker, disk = report["the_broker"], report["the_disk"]
    assert broker["requests_a_second"]["p50"] == 120 and broker["requests_a_second"]["max"] == 300
    assert broker["seconds_to_answer"] == {
        "p50": 0.061,
        "p90": 0.061,
        "p99": 0.061,
        "p99_of_the_worst_5_minutes": 2.9,
        "worst_at": "2026-12-23T05:08Z",
    }
    assert disk["ms_a_flush"]["p50"] == 4.0 and disk["ms_a_flush"]["max"] == 90.5
    assert disk["flushes_a_second"]["max"] == 450 and disk["mb_written_a_second"] == {}
    assert disk["share_of_the_time_something_waited_for_it"]["max_at"] == "2026-12-23T05:08Z"


def test_what_a_quarter_hour_brings_shows_in_the_minute_after_it():
    # a value stands at the end of its minute: 04:31 is about 04:30, right after a quarter hour
    values = {START + 60 * i: 9.0 if (START // 60 + i) % 15 == 1 else 1.0 for i in range(121)}
    assert hostreport.by_step(values, 900, 60) == [9.0] + [1.0] * 14
    assert hostreport.by_step({START: 5.0}, 900, 60).count(None) == 14
    assert hostreport.by_step(values, 900, 60, sum)[0] == 9.0 * 8


def test_the_cpu_time_the_host_was_given_dips_when_its_neighbours_jobs_start():
    def get(path, params):
        if params["query"] != "sum(rate(node_cpu_seconds_total[30s]))":
            return []
        times = range(params["start"], params["end"] + 1, params["step"])
        # the two looks after every full five minutes see less of it
        values = [[t, "3.0" if t % 300 in (15, 30) else "4.4"] for t in times]
        return [{"metric": {}, "values": values}]

    report = hostreport.report(get, START, START + 3600)
    five = report["the_usual_five_minutes_by_15_seconds"]
    assert five == {"host, cores given": [3.0, 3.0] + [4.4] * 18}
    assert report["the_usual_minute_after_a_quarter_hour"] == {}


def test_the_slowest_moments_come_with_what_was_going_on_around_them():
    def every_look(usual, **others):
        at = {START + int(s): v for s, v in others.items()}
        return {t: at.get(t, usual) for t in range(START, START + 3601, 15)}

    found = hostreport.slowest(
        {
            "lane 0, seconds behind, p99": every_look(0.5, **{"600": 6.0, "615": 5.5, "2400": 3.0}),
            "lane 1, seconds behind, p99": every_look(0.4, **{"1500": 9.0, "3600": 2.0}),
            "host, cores given": every_look(4.4, **{"1485": 1.8}),
        }
    )
    # The second-worst look is a part of the first moment, and only the worst three count
    assert [m["from"] for m in found] == [f"2026-12-23T{at}Z" for at in ("04:37:00", "04:52:00", "05:07:00")]
    assert found[0]["lane 0, seconds behind, p99"] == [0.5] * 4 + [6.0, 5.5] + [0.5] * 3
    assert found[1]["host, cores given"] == [4.4] * 3 + [1.8] + [4.4] * 5
    assert hostreport.slowest({}) == []


def test_a_list_of_numbers_is_printed_on_one_line():
    found = {"frames": {"p50": 1}, "by step": [1.5, None, 2.0], "moments": [{"at": "x", "given": [4.4, 3.0]}]}
    printed = hostreport.printed(found)
    assert json.loads(printed) == found
    assert "[ 1.5, null, 2.0 ]" in printed and "[ 4.4, 3.0 ]" in printed


def test_the_least_cpu_time_it_was_given():
    values = {START + 60 * i: 4.4 for i in range(100)} | {START + 60 * 7: 2.123, START + 60 * 9: 3.0}
    assert hostreport.least(values) == {"p5": 4.4, "min": 2.12, "min_at": "2026-12-23T04:35Z"}
    assert hostreport.least({}) == {}


class Gaps:
    """ClickHouse with these gaps: minutes after the start, the connection, why, and how long."""

    def __init__(self, *rows, missing=()):
        self.rows, self.missing = rows, missing

    def query(self, sql):
        if "quantilesTiming" in sql:
            assert f"ts >= {START}000 AND ts < " in sql
            return "[0,[null,null,null],0]\n" if "pm.trades" in sql else "[2000,[710,990,5204.5],25]\n"
        assert f"until >= {START}000 AND at < " in sql
        empty = {"kind": "session", "conn": "", "reason": "", "missing": 0}
        rows = [
            empty | {"at": at, "until": at + int(seconds * 1000), "conn": conn, "reason": why}
            for minute, conn, why, seconds in self.rows
            for at in [int((START + 60 * minute) * 1000)]
        ]
        now = START * 1000
        rows += [empty | {"kind": "seq", "at": now, "until": now, "missing": n} for n in self.missing]
        return "\n".join(json.dumps(row) for row in sorted(rows, key=lambda row: row["at"]))


def test_every_gap_has_a_reason_and_they_add_up():
    store = Gaps(
        (-1, "l0c000", "1006", 90.0),  # it began before the window
        *((10, f"l0c{n:03}", "1006", 1.5) for n in range(34)),
        *((10.5, f"l1c{n:03}", "4000 no PONG", 30.0 + n) for n in range(9)),
        (11, "l0c001", "1006", 40.04),
        (12, "l0c001", "4000 no PONG, packets not read", 49.26),
        missing=(3, 4),
    )
    found = hostreport.report(answers(), START, START + 3600, store)["gaps"]
    assert found["recorded"] == sum(why["gaps"] for why in found["by_reason"].values()) == 45
    assert found["updates_missed"] == 7
    assert found["by_reason"] == {
        "1006": {"gaps": 35, "usual_seconds": 1.5, "longest_seconds": 40.0},
        "4000 no PONG": {"gaps": 9, "usual_seconds": 34.0, "longest_seconds": 38.0},
        "4000 no PONG, packets not read": {"gaps": 1, "usual_seconds": 49.3, "longest_seconds": 49.3},
    }
    assert found["minutes_with_the_most"] == [
        {"at": "2026-12-23T04:38Z", "1006": 34, "4000 no PONG": 9},
        {"at": "2026-12-23T04:39Z", "1006": 1},
        {"at": "2026-12-23T04:40Z", "4000 no PONG, packets not read": 1},
    ]
    assert found["each_of_the_rare_ones"] == [
        {
            "from": "2026-12-23T04:40:00Z",
            "connection": "l0c001",
            "seconds": 49.3,
            "reason": "4000 no PONG, packets not read",
        }
    ]
    assert hostreport.report(answers(), START, START + 3600, Gaps())["gaps"]["by_reason"] == {}


def test_how_long_it_takes_until_a_row_is_stored():
    report = hostreport.report(answers(), START, START + 3600, Gaps())
    assert report["seconds_until_stored"] == {
        "tob": {"rows": 2000, "p50": 0.71, "p90": 0.99, "p99": 5.2, "over_5_s_pct": 1.25}
    }


def test_lost_time_is_counted_over_all_connections():
    planned = [({"lane": "0"}, [4.0]), ({"lane": "1"}, [2.0])]
    store = Gaps(
        (-1, "l0c000", "1006", 90.0),  # 30 s of it in the window
        *((10 + n / 60, f"l0c{n:03}", "stopped", 40.0 + n) for n in range(4)),  # from the last one's stop
        (59.5, "l1c000", "1006", 60.0),  # it ends after the window
        (30, "l1c001", "1006", 0.5),
    )
    get = answers(
        pmrt_capture_connections=planned, pmrt_normalizer_source_lag_seconds=[({"lane": "1"}, [2.5])]
    )
    report = hostreport.report(get, START, START + 3600, store)
    lanes = {
        "lane 0": {
            "connections": 4.0,
            "fewest_connections": 4,
            "seconds_lost_on_all_of_them": 196,
            "out_of_date_pct": round(100 * 196 / 4 / 3600, 4),
            "seconds_with_every_one_down": 37.0,  # from the last one's stop until the first is back
        },
        "lane 1": {
            "connections": 2.0,
            "fewest_connections": 2,
            "seconds_lost_on_all_of_them": 30,
            "out_of_date_pct": round(100 * 30.5 / 2 / 3600, 4),
            "seconds_with_every_one_down": 0.0,
        },
    }
    assert report["lost_time"] == lanes
    assert report["by_day"] == {
        "2026-12-23": {
            "lane 0": lanes["lane 0"] | {"over_5_s_pct": None},
            "lane 1": lanes["lane 1"] | {"over_5_s_pct": 2.5},
        }
    }
    # Two days, each with its own part of the window
    midnight = START // 86_400 * 86_400 + 86_400
    days = hostreport.report(get, START, midnight + 3600, store)["by_day"]
    assert [*days] == ["2026-12-23", "2026-12-24"]
    assert days["2026-12-23"]["lane 1"]["seconds_lost_on_all_of_them"] == 60
    assert days["2026-12-24"]["lane 1"]["seconds_lost_on_all_of_them"] == 0


def test_the_goal_is_missed_when_it_stays_over_it_for_ten_minutes():
    slow = ((5, 15), (20, 31), (49, 60))  # minutes; the first is one short
    values = {START + 60 * i: 9.04 if any(a <= i < b for a, b in slow) else 1.0 for i in range(60)}
    assert hostreport.stretches(values) == [
        {"from": "2026-12-23T04:48Z", "minutes": 10, "most_seconds": 9.0},
        {"from": "2026-12-23T05:17Z", "minutes": 10, "most_seconds": 9.0},
    ]
    assert hostreport.stretches({}) == []


def test_books_are_compared_with_polymarkets_own():
    report = hostreport.report(
        answers(
            pmrt_normalizer_book_checks_total=[({"outcome": "match"}, [2_000_000.0])],
            pmrt_normalizer_snapshots_compared_total=[
                ({"result": "same"}, [9_999.0]),
                ({"result": "sizes differ"}, [1.0]),
                ({"result": "levels missing"}, [0.0]),
            ],
            pmrt_normalizer_books_until_gaps_total=[
                ({"result": "nothing missed"}, [476.0]),
                ({"result": "a change missed"}, [0.0]),
            ],
        ),
        START,
        START + 3600,
    )
    assert report["books_against_polymarkets_own"] == {
        "best_prices": {"compared": 2_000_000, "the_same_pct": 100.0, "different": {}},
        "every_level": {"compared": 10_000, "the_same_pct": 99.99, "different": {"sizes differ": 1}},
        "until_a_gap": {"compared": 476, "the_same_pct": 100.0, "different": {}},
    }


def test_a_long_window_is_asked_for_in_pieces():
    asked = []

    def get(path, params):
        asked.append((params["start"], params["end"]))
        values = [[t, "1"] for t in range(params["start"], params["end"] + 1, params["step"])]
        assert len(values) <= hostreport.MOST_POINTS
        return [{"metric": {}, "values": values}]

    values = hostreport.Window(get, START, START + 14 * 86_400).series("up")["all"]
    assert len(asked) == 3 and len(values) == 14 * 1_440 + 1


def test_a_host_that_stood_still_shows_in_the_time_between_two_looks():
    def get(path, params):
        if params["query"] != "timestamp(node_load1)":
            return []
        times = range(params["start"], params["end"] + 1, params["step"])
        looks = [t for t in range(START - 60, START + 3600, 15) if not START + 600 < t < START + 650]
        newest = [max(look for look in looks if look <= t) for t in times]
        return [{"metric": {}, "values": [[t, str(at)] for t, at in zip(times, newest, strict=True)]}]

    report = hostreport.report(get, START, START + 3600)
    assert report["longest_seconds_the_host_stood_still"] == [{"until": "2026-12-23T04:39Z", "seconds": 60}]


def test_a_window_is_utc_and_in_the_past():
    args = hostreport.parse_args(["--start", "2026-12-20T04:28Z", "--hours", "5"])
    assert args.end - args.start == 5 * 3600
    with pytest.raises(SystemExit):
        hostreport.parse_args(["--start", "2999-01-01T00:00Z", "--hours", "5"])


def test_how_late_updates_arrive_and_what_the_sockets_say():
    n = 61
    report = hostreport.report(
        answers(
            **{
                'le=~"1|1.0"': [({}, [2.5])],
                'le=~"10|10.0"': [({}, [0.7])],
                # By minute, two of them late. The last one stands for the whole window
                'le=~"30|30.0"': [({}, [0.0] * 30 + [5.0, 1.2] + [0.0] * (n - 33) + [0.4567])],
                "packets_out_of_order": [({}, [0.01] * 40 + [3.0] * (n - 40))],
                "pmrt_capture_packets_total": [({}, [4000.0] * n)],
                "pmrt_capture_unread_bytes": [({}, [2.0] * (n - 1) + [900.0])],
            }
        ),
        START,
        START + 3600,
    )
    assert report["how_late_updates_arrive"] == {
        "over_1_s_pct": 2.5,
        "over_10_s_pct": 0.7,
        "over_30_s_pct": 0.457,
        "minutes_with_over_1_pct_later_than_30_s": 2,
        "of_minutes": n,
    }
    sockets = report["the_sockets"]
    assert sockets["packets_a_second"]["mean"] == 4000
    assert (sockets["out_of_order_pct"]["p50"], sockets["out_of_order_pct"]["max"]) == (0.01, 3.0)
    assert sockets["kb_waiting_to_be_read"]["max"] == 900
