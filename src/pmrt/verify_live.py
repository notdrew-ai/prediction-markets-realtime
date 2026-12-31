"""Checks what the server has stored, every day, against a replay of what it received (ADR 0037).

``verify_store`` does that for a whole test run. The server's raw topic only goes back 6 hours, so this
takes 35 minutes of it with the top of an hour in them, so that every table has rows: it starts from a
checkpoint the normalizer saved before them, replays both lanes, and compares the rows with the ones in
ClickHouse, table by table. They must be the same rows, none missing and none too many. And no record may
be missing on the way before that: capture numbers them all (ADR 0041).

    python -m pmrt.verify_live                              # the service: every day at 08:20 UTC
    python -m pmrt.verify_live --start 2027-01-08T06:55Z    # a window within the last 6 hours, now
    python -m pmrt.verify_live --last                       # what the last checks found

Names and results are compared one way only, as rows that should be there: a later listing replaces a
name's row, and a result can come long after its market closed.
"""

from __future__ import annotations

import argparse
import logging
import os
import signal
import subprocess
import sys
import threading
import time
from array import array
from collections.abc import Callable, Iterator, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import orjson

from pmrt import lanes
from pmrt.kafka import client_config
from pmrt.metrics import gauge, serve
from pmrt.normalize import checkpoint
from pmrt.normalize.derived import TOPICS
from pmrt.normalize.processor import Processor
from pmrt.normalize.replay import feed, single_partition
from pmrt.sink.clickhouse import TABLE_FOR_TOPIC, ClickHouseHttp
from pmrt.verify_store import IDENTITY, IDENTITY_SQL, MASK, fingerprint

log = logging.getLogger("pmrt.verify_live")

DAILY_AT = 8 * 3600 + 20 * 60  # seconds after midnight UTC: the feed's quiet hours, before the backup
MINUTES = 35
FROM_HOUR_S = -300  # the daily window starts 5 minutes before the top of an hour
BEFORE_S = 300  # between the checkpoint and the window
AFTER_S = 600  # past its end: what a connection that was behind brought in late
RETRY_S = 900
CHECKPOINTS = Path("/state")  # each lane's normalizer's folder, as 0 and 1
RESULTS = Path("/var/lib/pmrt/checks.jsonl")  # one line a check, and before them when it all began
KEPT = 100  # results
HOUR, DAY = 3600, 86_400

# When a row is from, in milliseconds, here and in ClickHouse. A gap is written when it ends
ROW_MS: dict[str, Callable[[dict[str, Any]], int | None]] = {
    "pm.tob": lambda r: r["ts"],
    "pm.trades": lambda r: r["ts"],
    "pm.depth_1m": lambda r: r["minute"],
    "pm.books_15m": lambda r: r["at"],
    "pm.liquidity_1h": lambda r: r["at"],
    "pm.coverage_1m": lambda r: r["minute"],
    "pm.gaps": lambda r: r["to_ns"] // 1_000_000 if r["kind"] == "session" else r["ts"],
    "pm.outcomes": lambda r: r["listed_ts"],
    "pm.lifecycle": lambda r: r["ts"],
}
ROW_MS_SQL = {
    "pm.tob": "ts",
    "pm.trades": "ts",
    "pm.depth_1m": "minute",
    "pm.books_15m": "at",
    "pm.liquidity_1h": "at",
    "pm.coverage_1m": "minute",
    "pm.gaps": "if(kind = 'session', intDiv(to_ns, 1000000), ts)",
}
ONE_WAY = ("pm.outcomes", "pm.lifecycle")  # these only have to be there
ASK = 1_000  # rows of those looked up at once


class Rows:
    """The different rows of a window, as each table's number of them and the sum of their
    fingerprints. The same row can come twice, minutes apart. 35 minutes are millions of rows, so
    they're kept as plain numbers, 8 bytes each, and told apart a part at a time at the end."""

    PARTS = 64

    def __init__(self, start_ms: int, end_ms: int) -> None:
        self.start_ms, self.end_ms = start_ms, end_ms
        self.seen = {table: [array("Q") for _ in range(self.PARTS)] for table in ROW_MS_SQL}
        self.there: dict[str, set[str]] = {table: set() for table in ONE_WAY}

    def __call__(self, kind: str, row: dict[str, Any]) -> None:
        table = TABLE_FOR_TOPIC[TOPICS[kind]]
        at = ROW_MS[table](row)
        if at is None or not self.start_ms <= at < self.end_ms:
            return
        identity = IDENTITY[table](row)
        if table in self.there:
            self.there[table].add(identity)
        else:
            number = fingerprint(identity)
            self.seen[table][number % self.PARTS].append(number)

    def tables(self) -> dict[str, dict[str, int]]:
        out = {}
        for table, parts in self.seen.items():
            rows = total = 0
            for part in parts:
                different = set(part)
                rows += len(different)
                total += sum(different)
            out[table] = {"rows": rows, "fingerprint": total & MASK}
        return out


class CheckError(Exception):
    """Why a check couldn't be done, fit for a public log."""


def replay(brokers: str, topic: str, saved: dict[str, Any], lane: int, rows: Rows) -> tuple[int, int]:
    """From the checkpoint to a while after the window; returns how many records that was, and how many
    were missing, by the numbers capture gave them."""
    from confluent_kafka import Consumer, TopicPartition

    processor = Processor(rows, lane=lane)
    processor.restore(saved.pop("state"))
    until_ns = (rows.end_ms + AFTER_S * 1000) * 1_000_000
    consumer = Consumer(
        client_config(
            brokers,
            **{
                "group.id": f"pmrt-verify-{os.getpid()}",
                "enable.auto.commit": False,
                "auto.offset.reset": "error",
                "max.partition.fetch.bytes": 16 << 20,
                "queued.max.messages.kbytes": 32 << 10,  # the broker sends faster than this reads
            },
        )
    )
    records = 0
    try:
        partition, offset = single_partition(consumer, topic), saved["offset"]
        low, end = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=30)
        if offset < low:
            raise CheckError(f"lane {lane}'s raw topic doesn't go back that far any more")
        consumer.assign([TopicPartition(topic, partition, offset)])
        while offset < end:  # as it was at the start: what was received up to now is all there
            messages = consumer.consume(num_messages=100, timeout=30.0)
            if not messages:
                raise CheckError("the broker stopped answering")
            for msg in messages:
                if msg.error():
                    raise CheckError(f"the raw topic can't be read: {msg.error().name()}")
                count, received = feed(processor, msg)
                records += count
                offset = msg.offset() + 1
                if received >= until_ns:
                    return records, processor.records_missing
        return records, processor.records_missing
    finally:
        consumer.close()


def stored(clickhouse: ClickHouseHttp, table: str, start_ms: int, end_ms: int) -> dict[str, int]:
    """The rows ClickHouse has from that time. A table that's sorted by it is asked to look at
    nothing else first: with FINAL it would otherwise merge everything it has."""
    when = ROW_MS_SQL[table]
    first = "WHERE" if table == "pm.gaps" else "PREWHERE"
    text = clickhouse.query(
        "SELECT count() AS rows, "  # noqa: S608 (constants, and numbers)
        f"sumWithOverflow(reinterpretAsUInt64(substring(MD5({IDENTITY_SQL[table]}), 1, 8))) AS fingerprint "
        f"FROM {table} FINAL {first} {when} >= {start_ms} AND {when} < {end_ms} "
        "SETTINGS max_threads = 1 FORMAT JSONEachRow"
    )
    row = orjson.loads(text)
    return {"rows": int(row["rows"]), "fingerprint": int(row["fingerprint"]) & MASK}


def there(clickhouse: ClickHouseHttp, table: str, wanted: list[str]) -> int:
    """How many of these rows ClickHouse has, whenever they're from."""
    found, key = 0, IDENTITY_SQL[table]
    for start in range(0, len(wanted), ASK):
        some = ", ".join(f"'{one}'" for one in wanted[start : start + ASK])
        found += int(clickhouse.query(f"SELECT uniqExact({key}) FROM {table} WHERE {key} IN ({some})"))  # noqa: S608
    return found


def check(
    brokers: str,
    clickhouse: ClickHouseHttp,
    start_s: int,
    minutes: int = MINUTES,
    *,
    lane_count: int = 1,
    checkpoints: Path = CHECKPOINTS,
    topics: Sequence[str] = (),
) -> dict[str, Any]:
    """Compare one window. Raises CheckError if it can't be done. ``topics``: each lane's raw topic,
    if they aren't the usual ones (tests)."""
    end_s = start_s + minutes * 60
    if time.time() < end_s + AFTER_S:
        raise CheckError(f"that window is over {AFTER_S // 60} minutes after {utc(end_s)}")
    rows, records, missing, began = Rows(start_s * 1000, end_s * 1000), 0, 0, time.monotonic()
    for lane in range(lane_count):
        newest = checkpoints / str(lane) / "normalizer.ckpt.json.gz"
        path = checkpoint.newest_before(newest, start_s - BEFORE_S)
        topic = topics[lane] if topics else lanes.raw_topic(lane_count, lane)
        saved = checkpoint.load(path, topic) if path else None
        if saved is None:
            raise CheckError(f"lane {lane} has no checkpoint from before {utc(start_s)}")
        replayed, lost = replay(brokers, topic, saved, lane, rows)
        records, missing = records + replayed, missing + lost
    tables = {}
    for table, want in rows.tables().items():
        got = stored(clickhouse, table, rows.start_ms, rows.end_ms)
        tables[table] = {"implied": want["rows"], "stored": got["rows"], "same": want == got}
    for table, wanted in rows.there.items():
        got = there(clickhouse, table, sorted(wanted))
        tables[table] = {"implied": len(wanted), "stored": got, "same": got == len(wanted)}
    return {
        "start": start_s,
        "minutes": minutes,
        "finished": int(time.time()),
        "seconds": round(time.monotonic() - began),
        "records": records,
        "missing": missing,
        "ok": not missing and all(table["same"] for table in tables.values()),
        "tables": tables,
    }


def utc(at: float) -> str:
    return datetime.fromtimestamp(at, UTC).strftime("%Y-%m-%d %H:%M")


def printed(result: dict[str, Any]) -> list[str]:
    end = result["start"] + result["minutes"] * 60
    line = "{:<16} {:>18} {:>12}  {}"
    return [
        f"{utc(result['start'])} to {utc(end)[-5:]} UTC: {result['records']:,} records replayed,"
        f" in {result['seconds'] / 60:.0f} minutes",
        line.format("table", "rows they make", "rows stored", ""),
        *(
            line.format(
                table.removeprefix("pm."),
                f"{found['implied']:,}",
                f"{found['stored']:,}",
                "the same" if found["same"] else "DIFFERENT",
            )
            for table, found in result["tables"].items()
        ),
        "No difference."
        if all(found["same"] for found in result["tables"].values())
        else "THE STORE DIFFERS from what was received.",
        f"Records that capture sent and that never arrived, by their numbers: {result['missing']:,}",
    ]


class Results:
    """What the checks found, one line each, newest last. The first line says since when there are any."""

    def __init__(self, path: Path = RESULTS, clock: Callable[[], float] = time.time) -> None:
        self.path = path
        if not path.exists():
            self._write([{"since": int(clock())}])

    def _read(self) -> list[dict[str, Any]]:
        return [orjson.loads(line) for line in self.path.read_bytes().splitlines() if line]

    def _write(self, lines: list[dict[str, Any]]) -> None:
        tmp = self.path.with_name(self.path.name + ".tmp")
        with tmp.open("wb") as out:
            out.write(b"".join(orjson.dumps(line) + b"\n" for line in lines))
            out.flush()
            os.fsync(out.fileno())  # a power cut right after leaves the old file or this one, whole
        os.replace(tmp, self.path)

    @property
    def since(self) -> int:
        return self._read()[0]["since"]

    def all(self) -> list[dict[str, Any]]:
        return self._read()[1:]

    def add(self, result: dict[str, Any]) -> None:
        first, *lines = self._read()
        self._write([first, *[*lines, result][-KEPT:]])

    def in_a_row(self) -> int:
        """On how many days in a row, up to the newest one, the daily check found no difference."""
        days, last = 0, None
        for result in reversed([r for r in self.all() if r.get("daily")]):
            day = result["start"] // DAY
            if not result["ok"] or (last is not None and day != last - 1):
                break
            days, last = days + 1, day
        return days

    def lines(self) -> list[str]:
        daily = f"{DAILY_AT // HOUR:02}:{DAILY_AT % HOUR // 60:02}"
        out = [f"Checked every day at {daily} UTC since {utc(self.since)}"]
        for result in self.all()[-21:]:
            rows = sum(table["implied"] for table in result["tables"].values())
            different = [
                name.removeprefix("pm.") for name, table in result["tables"].items() if not table["same"]
            ]
            wrong = [f"DIFFERENT in {', '.join(different)}"] if different else []
            if missing := result.get("missing"):  # not counted before ADR 0041
                wrong.append(f"{missing:,} RECORDS NEVER ARRIVED")
            out.append(
                f"{utc(result['start'])} UTC, {result['minutes']} minutes"
                f"{'' if result.get('daily') else ' (by hand)'}: {rows:,} rows, "
                + (" and ".join(wrong) or "no difference")
            )
        days = self.in_a_row()
        return [*out, f"Days in a row without a difference: {days}"]


def daily_start(now_s: float, minutes: int = MINUTES) -> int:
    """The start of the newest window that can be checked and has the top of an hour in it."""
    latest = now_s - AFTER_S - minutes * 60 - FROM_HOUR_S
    return int(latest) // HOUR * HOUR + FROM_HOUR_S


def due(now_s: float, results: Results) -> bool:
    """Whether the last daily check is from before the last time one should have been done."""
    last_time = int(now_s - DAILY_AT) // DAY * DAY + DAILY_AT
    done = [result["finished"] for result in results.all() if result.get("daily")]
    return max(done, default=results.since) < last_time


class Service:
    """Looks whether a check is due, and has another process do it: that one needs as much memory as
    a normalizer, and gives it back when it ends. Collected by Prometheus."""

    def __init__(self, results: Results, clock: Callable[[], float] = time.time) -> None:
        self.results, self.clock, self.try_after = results, clock, 0.0

    def step(self, stop: threading.Event) -> None:
        now = self.clock()
        if now < self.try_after or not due(now, self.results):
            return
        start = datetime.fromtimestamp(daily_start(now), UTC).strftime("%Y-%m-%dT%H:%MZ")
        child = subprocess.Popen(  # noqa: S603 (this module, with a time)
            [sys.executable, "-m", "pmrt.verify_live", "--start", start, "--daily"]
        )
        while child.poll() is None:
            if stop.wait(1.0):
                child.terminate()
                child.wait()
                return
        if due(self.clock(), self.results):  # it couldn't be done
            log.warning("no check, trying again in %d minutes", RETRY_S // 60)
            self.try_after = self.clock() + RETRY_S

    def collect(self) -> Iterator[Any]:
        found = self.results.all()
        last = found[-1] if found else {"finished": self.results.since, "ok": True, "tables": {}}
        yield gauge(
            "pmrt_verify_finished_timestamp_seconds",
            "When the last check of the store against a replay finished; before the first, when they began",
            last["finished"],
        )
        yield gauge(
            "pmrt_verify_tables_different",
            "Tables that differed from the replay in the last check",
            sum(not table["same"] for table in last["tables"].values()),
        )
        yield gauge(
            "pmrt_verify_days_in_a_row",
            "Days in a row whose check found no difference",
            self.results.in_a_row(),
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m pmrt.verify_live", description=__doc__.splitlines()[0])
    parser.add_argument("--start", help="check the window that starts then (UTC), as in 2027-01-08T06:55Z")
    parser.add_argument("--minutes", type=int, default=MINUTES)
    parser.add_argument("--daily", action="store_true", help="count it as the day's check")
    parser.add_argument("--last", action="store_true", help="print what the last checks found")
    args = parser.parse_args(argv)
    logging.basicConfig(
        level="INFO", format="%(asctime)s %(levelname)s %(name)s %(message)s", stream=sys.stderr
    )
    results = Results(Path(os.environ.get("VERIFY_RESULTS", RESULTS)))
    if args.last:
        print("\n".join(results.lines()))
        return 0
    if args.start:
        start = datetime.strptime(args.start, "%Y-%m-%dT%H:%MZ").replace(tzinfo=UTC)
        clickhouse = ClickHouseHttp(
            os.environ.get("CLICKHOUSE_URL", "http://127.0.0.1:8123"),
            os.environ.get("CLICKHOUSE_USER", "pmrt"),
            os.environ["CLICKHOUSE_PASSWORD"],
            timeout_s=1800,
        )
        try:
            result = check(
                os.environ.get("KAFKA_BROKERS", "127.0.0.1:19092"),
                clickhouse,
                int(start.timestamp()),
                args.minutes,
                lane_count=int(os.environ.get("LANES", "1") or 1),
            )
        except CheckError as exc:
            print(f"Not checked: {exc}")
            return 2
        results.add(result | ({"daily": True} if args.daily else {}))
        print("\n".join(printed(result)))
        return 0 if result["ok"] else 1

    from prometheus_client import CollectorRegistry

    service, stop = Service(results), threading.Event()
    registry = CollectorRegistry()
    registry.register(service)
    serve(registry, int(os.environ.get("METRICS_PORT", "9112")))
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, lambda *_: stop.set())
    while not stop.is_set():
        service.step(stop)
        stop.wait(30)
    return 0


if __name__ == "__main__":
    sys.exit(main())
