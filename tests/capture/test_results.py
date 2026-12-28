"""A market that leaves the listing is asked for until it's resolved, across restarts, and what
it paid goes to the raw topic."""

from __future__ import annotations

import json

import orjson

from pmrt import lanes
from pmrt.capture.frames import CONTROL, Session
from pmrt.capture.listing import LISTING
from pmrt.capture.results import ASK, GIVE_UP_S, MISSING, ResultRecorder, paid
from pmrt.capture.sinks import MemorySink


def market(n, prices=("1", "0"), **fields):
    """A closed market as the Gamma API lists it: lists inside it are JSON in a string."""
    return {
        "id": str(n),
        "conditionId": f"0x{n}",
        "enableOrderBook": True,
        "clobTokenIds": json.dumps([f"{n}y", f"{n}n"]),
        "outcomes": json.dumps(["Yes", "No"]),
        "outcomePrices": json.dumps(list(prices)),
        "closed": True,
        "closedTime": "2026-12-24 17:10:26.737346+00",
        "resolutionStatus": "resolved",
        "volumeNum": 2048.5,
        **fields,
    }


class Gamma:
    """Answers with the markets it knows, open or closed, among the ids it's asked for."""

    def __init__(self, *known):
        self.known = {m["id"]: m for m in known}
        self.asked: list[list[str]] = []
        self.down = False

    def __call__(self, url, params):
        assert params["closed"] == "any" and params["limit"] == ASK >= len(params["id"])
        self.asked.append(params["id"])
        if self.down:
            raise TimeoutError("no answer")
        return {"markets": [self.known[i] for i in params["id"] if i in self.known]}


class Clock:
    now = 1_766_600_000.0

    def __call__(self):
        return self.now


def recorder(gamma, clock=None, **options):
    sink = MemorySink()
    return ResultRecorder(sink, Session(LISTING), get_json=gamma, clock=clock or Clock(), **options)


def written(results):
    return [m for r in results.sink.records for m in orjson.loads(r.payload)["markets"]]


def test_a_market_that_leaves_the_listing_is_asked_for_and_what_it_paid_is_written_once():
    gamma = Gamma(market(2, ("0", "1")))
    results = recorder(gamma)
    assert results.look(["1", "2"]) == 0 and results.record() == 0
    assert gamma.asked == [] and results.sink.records == []

    assert results.look(["1"]) == 1 and results.record() == 1
    assert gamma.asked == [["2"]]
    [record] = results.sink.records
    assert (record.conn, record.kind, record.seq) == (LISTING, CONTROL, 1)
    assert written(results) == [
        {
            "id": "2",
            "condition_id": "0x2",
            "tokens": ["2y", "2n"],
            "outcomes": ["Yes", "No"],
            "paid": ["0", "1"],
            "closed": "2026-12-24 17:10:26.737346+00",
            "volume": 2048.5,
        }
    ]
    for _ in range(3):
        assert results.look(["1"]) == 0 and results.record() == 0
    assert gamma.asked == [["2"]] and results.overdue() == 0


def test_a_market_that_is_not_resolved_yet_is_asked_for_again():
    gamma = Gamma()
    results = recorder(gamma)
    results.look(["1", "2"])
    for asked in (1, 2):
        assert results.look(["1"]) == 0 and results.record() == 0
        assert len(gamma.asked) == asked and results.overdue() == 1
    gamma.known["2"] = market(2)
    assert results.look(["1"]) == 1 and results.record() == 1
    assert results.overdue() == 0


def still_open(n):
    return market(n, ("0.4", "0.6"), closed=False, closedTime=None, resolutionStatus=None)


def test_a_match_that_is_put_off_leaves_the_listing_and_is_not_overdue_until_it_closes(tmp_path):
    """Its markets are asked for all the same, also the ones a deploy hands back: they're open."""
    path, ids = tmp_path / "waiting.json", [str(n) for n in range(1, 37)]
    gamma = Gamma(*map(still_open, ids))
    results = recorder(gamma, path=path)
    results.look([*ids, "100"])
    path.with_name(MISSING).write_text(json.dumps([*ids, "100", "200"]))  # 200: Polymarket doesn't know it
    assert results.look(["100"]) == 0 and results.record() == 0
    assert results.overdue() == 1 and [sorted(asked) for asked in gamma.asked] == [sorted([*ids, "200"])]

    gamma.down = True  # what's known stays known
    assert results.look(["100"]) == 0 and results.overdue() == 1
    gamma.down = False

    after = recorder(gamma, path=path)  # a restart: it only knows once it has asked
    after.look(["100"])
    assert after.overdue() == 1
    gamma.known |= {m["id"]: market(m["id"], resolutionStatus="proposed") for m in map(still_open, ids)}
    assert after.look(["100"]) == 0 and after.overdue() == 37  # closed, and not decided yet
    gamma.known |= {m: market(m) for m in ids}
    assert after.look(["100"]) == 36 and after.record() == 36 and after.overdue() == 1


def test_a_market_that_comes_back_is_not_asked_for():
    gamma = Gamma()
    results = recorder(gamma)
    results.look(["1", "2"])
    results.look(["1"])
    assert results.look(["1", "2"]) == 0 and results.overdue() == 0
    assert len(gamma.asked) == 1


def test_many_are_asked_for_a_hundred_at_a_time_and_what_fails_stays_on_the_list():
    ids = [str(n) for n in range(1, 251)]
    gamma = Gamma(*(market(n) for n in ids))
    results = recorder(gamma)
    results.look([*ids, "1000"])
    gamma.down = True
    assert results.look(["1000"]) == 0 and results.record() == 0
    assert len(gamma.asked) == 1  # it doesn't go on against an API that's down
    assert results.overdue() == 250
    gamma.down, gamma.asked = False, []
    assert results.look(["1000"]) == 250 and results.record() == 250
    assert [len(asked) for asked in gamma.asked] == [100, 100, 50]
    assert len(results.sink.records) == 2  # 200 to a record, like the names


def test_what_closes_while_capture_is_down_is_asked_for_when_it_is_back(tmp_path):
    path, clock = tmp_path / "state" / "waiting.json", Clock()
    before = recorder(Gamma(), clock, path=path)
    before.look(["1", "2", "3"])
    before.record()
    clock.now += 3 * 86_400  # days later, whatever the saved listing's own limit
    after = recorder(Gamma(market(2), market(3)), clock, path=path)
    assert after.look(["1"]) == 2 and after.record() == 2


def test_what_was_just_written_is_written_again_after_a_restart_but_not_later(tmp_path):
    """Capture may stop before the broker has a result, so it's only crossed off a listing later."""
    path, gamma = tmp_path / "waiting.json", Gamma(market(2))
    first = recorder(gamma, path=path)
    first.look(["1", "2"])
    first.look(["1"])
    assert first.record() == 1
    second = recorder(gamma, path=path)
    assert second.look(["1"]) == 1 and second.record() == 1
    second.look(["1"])
    second.record()
    third = recorder(gamma, path=path)
    assert third.look(["1"]) == 0


def test_each_lane_asks_only_for_its_own_markets(tmp_path):
    path, ids = tmp_path / "waiting.json", [str(n) for n in range(40)]
    alone = recorder(Gamma(), path=path)
    alone.look(ids)
    alone.record()
    for lane in (0, 1):
        gamma = Gamma()
        recorder(gamma, path=path, lanes=2, lane=lane).look([])
        mine = [i for i in ids if lanes.lane_of(i, 2) == lane]
        assert [sorted(asked) for asked in gamma.asked] == [sorted(mine)]


def test_the_markets_a_deploy_found_without_a_result_are_asked_for_too(tmp_path):
    """Every lane gets the same list: it takes its own markets, and not the ones still listed."""
    ids = [str(n) for n in range(40)]
    for lane in (0, 1):
        path, gamma = tmp_path / str(lane) / "waiting.json", Gamma()
        missing = path.with_name(MISSING)
        path.parent.mkdir()
        missing.write_text(json.dumps(ids))
        mine = [i for i in ids if lanes.lane_of(i, 2) == lane]
        results = recorder(gamma, path=path, lanes=2, lane=lane)
        results.look(mine[:5])
        assert [sorted(asked) for asked in gamma.asked] == [sorted(mine[5:])]
        assert missing.exists()  # until they're on the list capture keeps itself
        results.record()
        assert not missing.exists()
        assert recorder(Gamma(), path=path, lanes=2, lane=lane).overdue() == len(mine[5:])

        missing.write_text("not a list")
        results.look(mine[:5])
        results.record()
        assert not missing.exists() and results.overdue() == len(mine[5:])


def test_a_market_that_never_gets_a_result_is_given_up_after_a_month():
    gamma, clock = Gamma(), Clock()
    results = recorder(gamma, clock)
    results.look(["1", "2"])
    results.look(["1"])
    clock.now += GIVE_UP_S + 1
    results.look(["1"])
    assert len(gamma.asked) == 1 and results.overdue() == 0


def test_a_list_that_cannot_be_read_is_ignored(tmp_path):
    path = tmp_path / "waiting.json"
    for body in (b"", b"[1, 2]", b'{"1": "soon"}', b"\xff"):
        path.write_bytes(body)
        assert recorder(Gamma(), path=path).waiting == {}


def test_only_a_resolved_market_with_a_price_for_every_token_has_a_result():
    assert paid(market(1))["paid"] == ["1", "0"]
    assert paid(market(1, volumeNum=None))["volume"] is None
    assert paid(market(1, ("0.69", "0.31")))["paid"] == ["0.69", "0.31"]  # called off
    older = market(1, resolutionStatus=None, umaResolutionStatus="resolved")
    assert paid(older)["paid"] == ["1", "0"]
    for fields in (
        {"closed": False},
        {"resolutionStatus": "proposed"},
        {"resolutionStatus": None},
        {"outcomePrices": None},
        {"outcomePrices": "[]"},
        {"outcomePrices": '["1"]'},
        {"outcomePrices": '["1", "2"]'},
        {"outcomePrices": '["won", "lost"]'},
        {"outcomePrices": "not a list"},
        {"outcomes": '["Yes"]'},
        {"clobTokenIds": None},
    ):
        assert paid(market(1, **fields)) is None, fields
