"""The host report's arithmetic, on a stand-in for Prometheus."""

from __future__ import annotations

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
                ]
            },
        ),
        START,
        START + 3600,
    )
    peak = report["busiest_15_minutes"]
    assert peak["from"] == "2026-12-23T05:08Z"  # the first 15 minutes with all the frames
    assert peak["frames_a_second"] == {"all": 6000, "lane 0": 4000, "lane 1": 2000}
    assert peak["cpu_us_a_frame"] == {"capture 0": 100, "capture 1": 150}  # the sink has no lane
    assert report["frames_a_second"]["all"]["max"] == 6000
    assert report["cores"]["sink"]["max"] == 0.2


def test_the_share_of_minutes_streaming_counts_missing_ones():
    rows = [({"lane": "0"}, [5.0] * 61), ({"lane": "1"}, [5.0] * 50 + [0.0] * 5)]  # then nothing
    report = hostreport.report(answers(pmrt_capture_frames_total=rows), START, START + 3600)
    assert report["streaming_share_of_minutes"] == {"lane 0": 1.0, "lane 1": round(50 / 61, 5)}


def test_a_window_is_utc_and_in_the_past():
    args = hostreport.parse_args(["--start", "2026-12-20T04:28Z", "--hours", "5"])
    assert args.end - args.start == 5 * 3600
    with pytest.raises(SystemExit):
        hostreport.parse_args(["--start", "2999-01-01T00:00Z", "--hours", "5"])
