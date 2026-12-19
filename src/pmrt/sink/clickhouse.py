"""Loads the derived topics into ClickHouse, at least once, stored once.

Rows are inserted exactly as they arrive (``FORMAT JSONEachRow``): the tables were
shaped to take them, so the sink never reshapes a row. Each insert names its columns
(read from ClickHouse when the schema is applied), so a field the table doesn't know is
rejected rather than dropped. Offsets are committed only after every table in a batch
accepted its rows, so a crash means the batch is loaded again, and ReplacingMergeTree
keeps one copy per row identity.

If ClickHouse rejects a batch as bad input, the batch is split in half until the
rows it rejects are isolated; those go to the dead-letter topic with the error, and
the rest are stored. Any other failure (ClickHouse down, a timeout) is retried with
backoff, without committing, for as long as it takes: the broker keeps the rows.
"""

from __future__ import annotations

import base64
import importlib.resources
import logging
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Protocol

import orjson

from pmrt.normalize.derived import TOPICS

log = logging.getLogger(__name__)

TABLE_FOR_TOPIC = {topic: "pm." + topic.removeprefix("pm.").removesuffix(".v1") for topic in TOPICS.values()}
DLQ_TOPIC = "pm.dlq.v1"
# ClickHouse error codes that mean "this input is wrong", not "try again later".
BAD_INPUT_CODES = {6, 26, 27, 38, 41, 53, 69, 70, 72, 117, 349}
_CODE = re.compile(r"Code: (\d+)")


def schema_statements() -> list[str]:
    """The statements in ``schema.sql``, comments removed (the HTTP interface takes one at a time)."""
    text = importlib.resources.files("pmrt.sink").joinpath("schema.sql").read_text()
    lines = [line for line in text.splitlines() if not line.lstrip().startswith("--")]
    return [stmt.strip() for stmt in "\n".join(lines).split(";") if stmt.strip()]


def apply_schema(clickhouse: ClickHouseHttp) -> int:
    """Create the database and tables if they don't exist, then read the columns each
    insert names. Returns the statement count."""
    statements = schema_statements()
    for statement in statements:
        clickhouse.query(statement)
    clickhouse.load_columns()
    return len(statements)


class InsertError(Exception):
    def __init__(self, status: int, text: str) -> None:
        super().__init__(f"HTTP {status}: {text[:500]}")
        self.status = status
        self.text = text

    @property
    def bad_input(self) -> bool:
        match = _CODE.search(self.text)
        return self.status == 400 or (match is not None and int(match.group(1)) in BAD_INPUT_CODES)


class Inserter(Protocol):
    def insert(self, table: str, rows: list[bytes]) -> None: ...


class ClickHouseHttp:
    """Inserts over ClickHouse's HTTP interface, with nothing but the standard library."""

    def __init__(self, url: str, user: str, password: str, *, timeout_s: float = 60.0) -> None:
        if not url.startswith(("http://", "https://")):
            raise ValueError("CLICKHOUSE_URL must be an http(s) URL")
        self.url = url.rstrip("/")
        token = base64.b64encode(f"{user}:{password}".encode()).decode()
        self.headers = {"Authorization": f"Basic {token}"}
        self.timeout_s = timeout_s
        self.columns: dict[str, list[str]] = {}  # table -> the columns an insert names

    def load_columns(self) -> None:
        """The columns rows fill: stored and EPHEMERAL ones (an EPHEMERAL ``id`` is taken
        and not stored). Not ALIAS or MATERIALIZED ones, and not ``_``-prefixed ones,
        which keep their defaults."""
        text = self.query(
            "SELECT concat(database, '.', table) AS t, groupArray(name) AS names FROM "
            "(SELECT database, table, name FROM system.columns WHERE database = 'pm' "
            "AND default_kind NOT IN ('ALIAS', 'MATERIALIZED') AND NOT startsWith(name, '_') "
            "ORDER BY database, table, position) GROUP BY t FORMAT JSONEachRow"
        )
        rows = [orjson.loads(line) for line in text.splitlines() if line.strip()]
        self.columns = {row["t"]: row["names"] for row in rows}

    def insert(self, table: str, rows: list[bytes]) -> None:
        columns = self.columns.get(table)
        if not columns:
            raise RuntimeError(f"no columns known for {table}: apply the schema first")
        params = {
            "query": f"INSERT INTO {table} ({', '.join(columns)}) FORMAT JSONEachRow",
            "input_format_skip_unknown_fields": "0",  # a new field is drift: reject, don't drop
        }
        self._post(params, b"\n".join(rows))

    def query(self, sql: str) -> str:
        # 64-bit integers as JSON numbers, not strings (ClickHouse quotes them by default)
        return self._post({"query": sql, "output_format_json_quote_64bit_integers": "0"}, b"").decode()

    def _post(self, params: dict[str, str], body: bytes) -> bytes:
        request = urllib.request.Request(  # noqa: S310 (scheme checked in __init__)
            f"{self.url}/?{urllib.parse.urlencode(params)}", data=body, headers=self.headers, method="POST"
        )
        try:
            with urllib.request.urlopen(request, timeout=self.timeout_s) as response:  # noqa: S310
                return response.read()
        except urllib.error.HTTPError as exc:
            raise InsertError(exc.code, exc.read().decode(errors="replace")) from exc


@dataclass
class SinkStats:
    batches: int = 0
    rows: dict[str, int] = field(default_factory=dict)
    dead_letters: int = 0
    retries: int = 0
    splits: int = 0
    inserts: int = 0  # successful INSERTs, and the seconds they took in total
    insert_seconds: float = 0.0
    failing_since: float | None = None  # unix time inserts started failing; None while they work
    last_stored: float | None = None  # unix time of the last successful insert


class Loader:
    """Inserts one batch per table, isolating rejected rows and retrying the rest."""

    def __init__(
        self,
        inserter: Inserter,
        dead_letter: Callable[[str, bytes, str], None],
        *,
        backoff_s: tuple[float, float] = (1.0, 30.0),
        sleep: Callable[[float], None] = time.sleep,
        stop: Callable[[], bool] = lambda: False,
        stats: SinkStats | None = None,
    ) -> None:
        self.inserter = inserter
        self.dead_letter = dead_letter
        self.backoff_s = backoff_s
        self.sleep = sleep
        self.stop = stop
        self.stats = stats if stats is not None else SinkStats()

    def load(self, batch: dict[str, list[bytes]]) -> bool:
        """Insert every table's rows; False only if stopped before everything was stored."""
        for topic, rows in batch.items():
            if rows and not self._load_table(TABLE_FOR_TOPIC[topic], rows):
                return False
        self.stats.batches += 1
        return True

    def _load_table(self, table: str, rows: list[bytes]) -> bool:
        delay = self.backoff_s[0]
        while True:
            try:
                self._insert_isolating(table, rows)
                self.stats.failing_since = None
                return True
            except InsertError as exc:
                log.warning("insert into %s failed, retrying in %.0f s: %s", table, delay, exc)
            except OSError as exc:  # connection refused, reset, timeout
                log.warning("insert into %s failed, retrying in %.0f s: %r", table, delay, exc)
            if self.stats.failing_since is None:
                self.stats.failing_since = time.time()
            if self.stop():
                return False
            self.stats.retries += 1
            self.sleep(delay)
            delay = min(self.backoff_s[1], delay * 2)

    def _insert_isolating(self, table: str, rows: list[bytes]) -> None:
        started = time.monotonic()
        try:
            self.inserter.insert(table, rows)
        except InsertError as exc:
            if not exc.bad_input:
                raise
            if len(rows) == 1:
                self.dead_letter(table, rows[0], exc.text[:1000])
                self.stats.dead_letters += 1
                return
            self.stats.splits += 1
            half = len(rows) // 2
            self._insert_isolating(table, rows[:half])
            self._insert_isolating(table, rows[half:])
            return
        self.stats.rows[table] = self.stats.rows.get(table, 0) + len(rows)
        self.stats.inserts += 1
        self.stats.insert_seconds += time.monotonic() - started
        self.stats.last_stored = time.time()


def run(
    consumer: Any,
    loader: Loader,
    should_stop: Callable[[], bool],
    *,
    max_rows: int = 20_000,
    max_wait_s: float = 1.0,
    on_batch: Callable[[SinkStats], None] | None = None,
) -> None:
    """Consume, load, commit, repeat. Commits only what was stored."""
    batch: dict[str, list[bytes]] = {}
    pending = 0
    started = time.monotonic()
    while True:
        stopping = should_stop()
        if not stopping:
            for msg in consumer.consume(num_messages=5_000, timeout=0.2):
                if msg.error():
                    log.warning("consumer error: %s", msg.error())
                    continue
                batch.setdefault(msg.topic(), []).append(msg.value())
                pending += 1
        full = pending >= max_rows or (pending and time.monotonic() - started >= max_wait_s)
        if full or (stopping and pending):
            if not loader.load(batch):
                return  # stopped mid-retry: nothing committed, the batch is loaded next time
            commit(consumer)
            if on_batch:
                on_batch(loader.stats)
            batch, pending, started = {}, 0, time.monotonic()
        elif not pending:
            started = time.monotonic()
        if stopping and not pending:
            return


def commit(consumer: Any, offsets: list[Any] | None = None) -> None:
    """Commit what was consumed (or ``offsets``); nothing new to commit isn't an error."""
    from confluent_kafka import KafkaError, KafkaException

    try:
        if offsets is None:
            consumer.commit(asynchronous=False)
        elif offsets:
            consumer.commit(offsets=offsets, asynchronous=False)
    except KafkaException as exc:
        if exc.args[0].code() != KafkaError._NO_OFFSET:
            raise
