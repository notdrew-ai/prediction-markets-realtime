"""Backs up what can't be fetched again, and brings it back (ADR 0024).

The tables kept for good (KEPT) go to S3-compatible storage: in full once a week, and on the
days between, what changed since that full one. ClickHouse's own BACKUP writes each one to
its disk as one zip file, and this service uploads it. Without BACKUP_S3_URL, backups are
off, and the service only says so.

    python -m pmrt.backup            # the service: every day at 09:45 UTC, the feed's quiet hours
    python -m pmrt.backup now        # one right now (--full for a full one)
    python -m pmrt.backup restore    # the newest one, into the ClickHouse at CLICKHOUSE_URL

A backup counts once its description, a small JSON file next to it in the bucket, is there,
and that's written last:

1. Freeze every table: a copy made of hard links, in a database of its own. The sink keeps
   writing, and what's counted next is exactly what's backed up.
2. Count each table's rows and fingerprint their values.
3. These tables only grow. If one has fewer rows than in the newest backup, stop: this
   server lost data, or it's a new one nothing was restored to, and its backups would push
   out the good ones.
4. BACKUP the frozen tables, under their own names, to ClickHouse's disk.
5. Restore that into a scratch database, and compare it with step 2.
6. Upload it, in pieces. The bucket checks each one against its MD5 as it arrives.
7. Only now delete the older ones. The disk keeps the same backups as the bucket, since the
   next one builds on the week's full one.
"""

from __future__ import annotations

import argparse
import base64
import contextlib
import hashlib
import logging
import os
import re
import shutil
import signal
import sys
import threading
import time
from collections.abc import Callable, Iterator
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import orjson

from pmrt.metrics import counter, gauge, serve
from pmrt.sink.clickhouse import ClickHouseHttp, InsertError, apply_schema

log = logging.getLogger("pmrt.backup")

KEPT = (  # every table of schema.sql that has no TTL (a test compares them)
    "trades",
    "lifecycle",
    "outcomes",
    "gaps",
    "liquidity_1h",
    "books_before_end",
    "coverage_1m",
    "coverage_daily",
)
FROZEN, SCRATCH = "pmrt_frozen", "pmrt_scratch"
DAY = 86_400
DAILY_AT = 9 * 3600 + 45 * 60  # seconds after midnight UTC
FULL_EVERY = 6.5 * DAY  # so the seventh day's is a full one, even if it starts a little early
KEEP_DAILY = 2  # each one holds everything since the full one, so older ones add nothing
LOCAL = "/var/lib/clickhouse/backups"  # where ClickHouse writes File('...') (docker/clickhouse/backups.xml)
NAME = re.compile(r"\d{4}-\d\d-\d\dT\d{6}Z(-full)?")  # only what's called this is ever read or deleted
PIECE = 64 << 20  # bytes of a backup in one request; it's held in memory
RETRY_S = (1800, 4 * 3600)  # after a failure: half an hour, then twice as long each time, up to this
LONGEST_S = 3 * 3600  # a BACKUP or RESTORE that takes longer is stuck

Tables = dict[str, tuple[int, int]]  # a table -> its rows, and the fingerprint of their values


class BackupError(Exception):
    """Why a backup or a restore stopped, in words that name no address."""


@dataclass
class Backup:
    name: str
    base: str | None  # the full backup it adds to; None for a full one
    taken: float  # unix time the tables were frozen
    bytes: int = 0  # what it added to the bucket
    pieces: int = 0  # how many objects hold it; 0: from before it was one file, so no longer readable
    tables: Tables = field(default_factory=dict)

    def to_json(self) -> bytes:
        return orjson.dumps(asdict(self), option=orjson.OPT_INDENT_2)

    @classmethod
    def from_json(cls, body: bytes) -> Backup:
        saved = orjson.loads(body)
        tables = {table: (rows, fingerprint) for table, (rows, fingerprint) in saved.pop("tables").items()}
        return cls(**saved, tables=tables)


def utc(at: float, form: str = "%Y-%m-%d %H:%M UTC") -> str:
    return datetime.fromtimestamp(at, UTC).strftime(form)


def due(now: float, backups: list[Backup]) -> str | None:
    """What to take now, "full" or "daily", given the backups there are (oldest first)."""
    if not backups:
        return "full"
    slot = (now - DAILY_AT) // DAY * DAY + DAILY_AT  # the last 09:45
    if backups[-1].taken >= slot:
        return None
    full = max(b.taken for b in backups if b.base is None)
    return "full" if slot - full >= FULL_EVERY else "daily"


def outdated(backups: list[Backup]) -> list[Backup]:
    """Which backups (oldest first) the newest full one and its latest dailies make useless."""
    full = [b for b in backups if b.base is None][-1]
    dailies = [b for b in backups if b.base == full.name]
    keep = {full.name, *(b.name for b in dailies[-KEEP_DAILY:])}
    return [b for b in backups if b.name not in keep]


def compare(want: Tables, got: Tables) -> dict[str, str]:
    """The tables that aren't the same, and how."""
    return {
        table: f"{got.get(table, (0, 0))[0]} rows instead of {rows}"
        if got.get(table, (0, 0))[0] != rows
        else "the same rows, but not the same values"
        for table, (rows, fingerprint) in want.items()
        if got.get(table) != (rows, fingerprint)
    }


def refuse_fewer(tables: Tables, earlier: list[Backup]) -> None:
    """Stop if a table has fewer rows than in the newest backup: they only grow."""
    fewer = {
        table: f"{tables[table][0]} rows, and {rows} in the newest backup"
        for table, (rows, _) in (earlier[-1].tables if earlier else {}).items()
        if table in tables and tables[table][0] < rows
    }
    if fewer:
        raise BackupError(f"tables that only grow have fewer rows than before: {fewer}. Restore first")


def kept_as(database: str, other: str) -> str:
    """Every kept table of one database under its name in another, for BACKUP and RESTORE."""
    return ", ".join(f"TABLE {database}.{table} AS {other}.{table}" for table in KEPT)


class Store:
    """The bucket: one folder per backup, with its zip file in pieces, and next to it its
    description, one JSON file. One file, because a free Backblaze account answers 2,500
    downloads a day, and ClickHouse's backups are thousands of small files."""

    def __init__(self, url: str, region: str, key_id: str, secret: str) -> None:
        import boto3  # only when backups are on: it's most of this process's memory
        from botocore.config import Config

        self.url = url.rstrip("/")
        parts = urlsplit(self.url)
        self.bucket, _, folder = parts.path.strip("/").partition("/")
        if parts.scheme not in ("http", "https") or not parts.netloc or not self.bucket:
            raise ValueError("BACKUP_S3_URL must be https://<endpoint>/<bucket>")
        self.folder = f"{folder}/" if folder else ""
        self.s3 = boto3.client(
            "s3",
            endpoint_url=f"{parts.scheme}://{parts.netloc}",
            region_name=region or "us-east-1",
            aws_access_key_id=key_id,
            aws_secret_access_key=secret,
            config=Config(
                s3={"addressing_style": "path"},
                # boto3 adds checksums of its own by default, which not every S3 lookalike takes
                request_checksum_calculation="when_required",
                response_checksum_validation="when_required",
                retries={"mode": "standard", "max_attempts": 5},
                connect_timeout=10,
                read_timeout=60,
            ),
        )

    def _keys(self, start: str = "") -> Iterator[tuple[str, int]]:
        pages = self.s3.get_paginator("list_objects_v2")
        for page in pages.paginate(Bucket=self.bucket, Prefix=self.folder + start):
            for found in page.get("Contents", []):
                yield found["Key"].removeprefix(self.folder), found["Size"]

    def backups(self) -> list[Backup]:
        """The complete ones, oldest first."""
        found = []
        for key, _ in self._keys():
            if key.endswith(".json") and NAME.fullmatch(key.removesuffix(".json")):
                found.append(Backup.from_json(self._get(key).read()))
        return sorted((b for b in found if b.pieces), key=lambda b: b.taken)

    def _get(self, key: str) -> Any:
        return self.s3.get_object(Bucket=self.bucket, Key=self.folder + key)["Body"]

    def unfinished(self, complete: list[Backup]) -> set[str]:
        """Folders without a JSON file: backups that failed, or were cut off."""
        folders = {key.split("/", 1)[0] for key, _ in self._keys() if "/" in key}
        return {name for name in folders if NAME.fullmatch(name)} - {b.name for b in complete}

    def size(self) -> int:
        return sum(size for _, size in self._keys())

    def upload(self, name: str, file: Path) -> int:
        """Returns how many pieces it took. The bucket refuses one that arrived with another MD5."""
        pieces = 0
        with file.open("rb") as zipped:
            while piece := zipped.read(PIECE):
                pieces += 1
                md5 = hashlib.md5(piece, usedforsecurity=False).digest()
                self.s3.put_object(
                    Bucket=self.bucket,
                    Key=f"{self.folder}{name}/{pieces:05}",
                    Body=piece,
                    ContentMD5=base64.b64encode(md5).decode(),
                )
        return pieces

    def download(self, backup: Backup, file: Path) -> None:
        """Under its own name only when it's whole: a file that's there isn't downloaded again."""
        file.parent.mkdir(parents=True, exist_ok=True)
        arriving = file.with_suffix(".part")
        with arriving.open("wb") as zipped:
            for piece in range(1, backup.pieces + 1):
                shutil.copyfileobj(self._get(f"{backup.name}/{piece:05}"), zipped)
        arriving.rename(file)

    def add(self, backup: Backup) -> None:
        """It's complete: its description is what makes it count."""
        self.s3.put_object(Bucket=self.bucket, Key=f"{self.folder}{backup.name}.json", Body=backup.to_json())

    def remove(self, name: str) -> None:
        """Every version of its files, so that the space is free at once; the JSON file goes
        first, so that a half-deleted backup never looks complete."""
        for prefix in (f"{name}.json", f"{name}/"):
            for page in self.s3.get_paginator("list_object_versions").paginate(
                Bucket=self.bucket, Prefix=self.folder + prefix
            ):
                for found in page.get("Versions", []) + page.get("DeleteMarkers", []):
                    self.s3.delete_object(Bucket=self.bucket, Key=found["Key"], VersionId=found["VersionId"])


class Backups:
    """Takes, checks and restores backups of one ClickHouse in one bucket."""

    def __init__(
        self,
        clickhouse: ClickHouseHttp,
        store: Store,
        local: Path,
        *,
        poll_s: float = 2.0,
        should_stop: Callable[[], bool] = lambda: False,
    ) -> None:
        self.clickhouse = clickhouse
        self.store = store
        self.local = local  # ClickHouse's own folder for backups, which this process shares
        self.poll_s = poll_s
        self.should_stop = should_stop

    def take(self, full: bool, now: float | None = None) -> Backup:
        earlier = self.store.backups()
        on_disk = {path.stem for path in self.local.glob("*") if NAME.fullmatch(path.stem)}
        for left_behind in (self.store.unfinished(earlier) | on_disk) - {b.name for b in earlier}:
            self._remove(left_behind)
        fulls = [b.name for b in earlier if b.base is None]
        base = None if full or not fulls or fulls[-1] not in on_disk else fulls[-1]
        taken = time.time() if now is None else now
        backup = Backup(utc(taken, "%Y-%m-%dT%H%M%SZ") + ("-full" if base is None else ""), base, taken)
        try:
            with self._frozen():
                backup.tables = self.count(FROZEN)
                refuse_fewer(backup.tables, earlier)
                settings = {"compression_method": "'store'"}  # a table's files are compressed already
                if base:
                    settings["base_backup"] = f"File('{base}.zip')"
                self._run(f"BACKUP {kept_as(FROZEN, 'pm')} TO File('{backup.name}.zip')", settings)
            with self._restored(backup):
                log.info("%s restores to what was backed up", backup.name)
            backup.bytes = self._file(backup.name).stat().st_size
            backup.pieces = self.store.upload(backup.name, self._file(backup.name))
            self.store.add(backup)
        except Exception:
            with contextlib.suppress(Exception):  # tried again next time: what matters is what failed
                self._remove(backup.name)
            raise
        for old in outdated([*earlier, backup]):
            self._remove(old.name)
        return backup

    def restore(self) -> tuple[Backup, Tables, int]:
        """The newest backup back into ``pm``, after comparing it with its description. Rows
        that are there already stay: the tables keep one of each. Also what's in ``pm`` then, and
        how many bytes had to come from the bucket."""
        backups = self.store.backups()
        if not backups:
            raise BackupError("there's no complete backup to restore")
        backup = backups[-1]
        needed = [b for b in backups if b.name in (backup.base, backup.name)]
        if len(needed) != (2 if backup.base else 1):
            raise BackupError(f"{backup.name} adds to {backup.base}, which isn't in the bucket")
        downloaded = 0
        for one in needed:
            if not self._file(one.name).exists():
                self.store.download(one, self._file(one.name))
                downloaded += self._file(one.name).stat().st_size
        apply_schema(self.clickhouse)
        with self._restored(backup):
            for table in KEPT:
                self.clickhouse.query(f"ALTER TABLE pm.{table} ATTACH PARTITION ALL FROM {SCRATCH}.{table}")
        return backup, self.count("pm"), downloaded

    def _file(self, name: str) -> Path:
        return self.local / f"{name}.zip"

    def _remove(self, name: str) -> None:
        self.store.remove(name)
        self._file(name).unlink(missing_ok=True)
        self._file(name).with_suffix(".part").unlink(missing_ok=True)
        shutil.rmtree(self.local / name, ignore_errors=True)  # a folder, before it was one file

    def count(self, database: str) -> Tables:
        """Rows and their values, not when they were inserted (``_inserted``): a row delivered
        twice is the same row."""
        found = {}
        for table in KEPT:
            row = self.clickhouse.query(
                "SELECT count() AS rows, sum(cityHash64(tuple(COLUMNS('^[^_]')))) AS fingerprint "  # noqa: S608
                f"FROM {database}.{table} FINAL SETTINGS max_threads = 1 FORMAT JSONEachRow"
            )
            found[table] = (orjson.loads(row)["rows"], orjson.loads(row)["fingerprint"])
        return found

    @contextlib.contextmanager
    def _database(self, name: str) -> Iterator[None]:
        """An empty database of our own, dropped at the end, or first if a crash left it."""
        self.clickhouse.query(f"DROP DATABASE IF EXISTS {name} SYNC")
        self.clickhouse.query(f"CREATE DATABASE {name}")
        try:
            yield
        finally:
            self.clickhouse.query(f"DROP DATABASE IF EXISTS {name} SYNC")

    @contextlib.contextmanager
    def _frozen(self) -> Iterator[None]:
        with self._database(FROZEN):
            for table in KEPT:
                self.clickhouse.query(f"CREATE TABLE {FROZEN}.{table} CLONE AS pm.{table}")
            yield

    @contextlib.contextmanager
    def _restored(self, backup: Backup) -> Iterator[None]:
        """The backup in a scratch database, once it's the same as what was backed up."""
        with self._database(SCRATCH):
            self._run(f"RESTORE {kept_as('pm', SCRATCH)} FROM File('{backup.name}.zip')")
            different = compare(backup.tables, self.count(SCRATCH))
            if different:
                raise BackupError(f"{backup.name} doesn't restore to what was backed up: {different}")
            yield

    def _run(self, sql: str, settings: dict[str, str] | None = None) -> None:
        """Start a BACKUP or RESTORE, which ClickHouse does in the background, and wait for it."""
        wanted = ", ".join(f"{k} = {v}" for k, v in {"async": "1", **(settings or {})}.items())
        started = self.clickhouse.query(f"{sql} SETTINGS {wanted}").split("\t")[0]  # its id, then its status
        deadline = time.monotonic() + LONGEST_S
        while True:
            answer = self.clickhouse.query(
                "SELECT status, error, query_id FROM system.backups "  # noqa: S608
                f"WHERE id = '{started}' FORMAT JSONEachRow"
            )
            if not answer.strip():
                raise BackupError("ClickHouse restarted in the middle")
            row: dict[str, Any] = orjson.loads(answer)
            if row["status"] in ("BACKUP_CREATED", "RESTORED"):
                return
            if row["status"] not in ("CREATING_BACKUP", "RESTORING"):
                raise InsertError(500, f"{row['status']}: {row['error']}")
            if self.should_stop() or time.monotonic() > deadline:
                self.clickhouse.query(f"KILL QUERY WHERE query_id = '{row['query_id']}' SYNC")
                raise BackupError("stopped before it was done")
            time.sleep(self.poll_s)


def reason(exc: Exception) -> str:
    """Why something failed, fit for a public log: ClickHouse's and S3's messages name the
    bucket, so of those only the kind of error."""
    if isinstance(exc, BackupError):
        return str(exc)
    if isinstance(exc, InsertError):
        kind = re.findall(r"\(([A-Z][A-Z0-9_]+)\)", exc.text)
        return f"ClickHouse: {kind[-1] if kind else f'HTTP {exc.status}'}"
    code = getattr(exc, "response", {}).get("Error", {}).get("Code")  # botocore's ClientError
    return f"{type(exc).__name__}{f' ({code})' if code else ''}"


class Service:
    """Looks twice a minute whether a backup is due, and takes it. Collected by Prometheus."""

    def __init__(self, backups: Backups | None, clock: Callable[[], float] = time.time) -> None:
        self.backups = backups
        self.clock = clock
        self.known: list[Backup] = []  # as of the last look into the bucket
        self.looked = False
        self.stored_bytes = 0
        self.taken = 0
        self.failed = 0
        self.seconds = 0.0
        self.try_after, self.wait = 0.0, RETRY_S[0]

    def step(self) -> None:
        if self.backups is None or self.clock() < self.try_after:
            return
        kind = "look"
        started = time.monotonic()
        try:
            if not self.looked:
                self._look()
            kind = due(self.clock(), self.known) or ""
            if not kind:
                return
            log.info("taking a %s backup", kind)
            backup = self.backups.take(full=kind == "full", now=self.clock())
            self._look()
        except Exception as exc:
            self.failed += 1
            self.looked = False  # look again first: it may have failed after the backup was complete
            log.exception("backup failed (%s): %s; trying again in %d minutes", kind, exc, self.wait // 60)
            self.try_after = self.clock() + self.wait
            self.wait = min(self.wait * 2, RETRY_S[1])
            return
        self.taken += 1
        self.wait = RETRY_S[0]
        self.seconds = time.monotonic() - started
        rows = sum(rows for rows, _ in backup.tables.values())
        log.info("%s: %d rows, %.1f MB new, in %.0f s", backup.name, rows, backup.bytes / 1e6, self.seconds)

    def _look(self) -> None:
        assert self.backups is not None  # noqa: S101 (step returns before this without a store)
        self.known = self.backups.store.backups()
        self.stored_bytes = self.backups.store.size()
        self.looked = True

    def collect(self) -> Iterator[Any]:
        fulls = [b.taken for b in self.known if b.base is None]
        yield gauge(
            "pmrt_backup_on", "1 if backups are set up (BACKUP_S3_URL)", int(self.backups is not None)
        )
        yield gauge(
            "pmrt_backup_newest_timestamp_seconds",
            "When the newest complete backup was taken; 0 if there is none",
            self.known[-1].taken if self.known else 0,
        )
        yield gauge(
            "pmrt_backup_full_timestamp_seconds",
            "When the newest full backup was taken",
            max(fulls, default=0),
        )
        yield gauge("pmrt_backup_stored_bytes", "The size of everything in the bucket", self.stored_bytes)
        yield gauge(
            "pmrt_backup_seconds", "How long the last one took, check and upload included", self.seconds
        )
        yield counter("pmrt_backup_taken", "Backups completed since the start", self.taken)
        yield counter("pmrt_backup_failed", "Attempts that failed since the start", self.failed)


def connect(**options: Any) -> Backups | None:
    """From the environment; None if backups are off."""
    url = os.environ.get("BACKUP_S3_URL", "").strip()
    if not url:
        return None
    store = Store(
        url,
        os.environ.get("BACKUP_S3_REGION", "").strip(),
        os.environ["BACKUP_S3_KEY_ID"].strip(),
        os.environ["BACKUP_S3_SECRET"].strip(),
    )
    clickhouse = ClickHouseHttp(
        os.environ.get("CLICKHOUSE_URL", "http://127.0.0.1:8123"),
        os.environ.get("CLICKHOUSE_USER", "pmrt"),
        os.environ["CLICKHOUSE_PASSWORD"],
        timeout_s=1800,  # counting months of rows on one thread takes a while
    )
    return Backups(clickhouse, store, Path(os.environ.get("BACKUP_LOCAL", LOCAL)), **options)


def print_restored(backup: Backup, now: Tables, downloaded: int) -> bool:
    """One line per table, and whether everything in the backup is there again."""
    kind = "a day's changes, on top of the week's full one" if backup.base else "a full one"
    print(f"Restored the backup of {utc(backup.taken)} ({kind}), {downloaded / 1e6:,.1f} MB from the bucket.")
    print(f"{'table':<18}{'rows backed up':>15}{'rows there now':>15}")
    for table, (rows, fingerprint) in backup.tables.items():
        found = now[table][0]
        note = "with rows of this server's own" if found >= rows else "ROWS MISSING"
        if now[table] == (rows, fingerprint):
            note = "the same values"
        print(f"{table:<18}{rows:>15,}{found:>15,}  {note}")
    if not compare(backup.tables, now):
        print("Every table is the same as when it was backed up.")
    return all(now[table][0] >= rows for table, (rows, _) in backup.tables.items())


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m pmrt.backup", description=__doc__.splitlines()[0])
    parser.add_argument("what", nargs="?", choices=["serve", "now", "restore"], default="serve")
    parser.add_argument("--full", action="store_true", help="with now: a full backup")
    args = parser.parse_args(argv)
    logging.basicConfig(
        level="INFO", format="%(asctime)s %(levelname)s %(name)s %(message)s", stream=sys.stderr
    )
    stop = threading.Event()
    backups = connect(should_stop=stop.is_set)
    if args.what != "serve":
        if backups is None:
            print("Backups are off: BACKUP_S3_URL isn't set.")
            return 1
        try:
            if args.what == "now":
                backup = backups.take(full=args.full)
                rows = sum(rows for rows, _ in backup.tables.values())
                print(f"{backup.name}: {rows:,} rows, {backup.bytes / 1e6:.1f} MB new")
                return 0
            return 0 if print_restored(*backups.restore()) else 1
        except Exception as exc:
            log.debug("failed", exc_info=True)
            print(f"Failed: {reason(exc)}")
            return 1

    from prometheus_client import CollectorRegistry

    service = Service(backups)
    registry = CollectorRegistry()
    registry.register(service)
    serve(registry, int(os.environ.get("METRICS_PORT", "9111")))
    log.info(
        "backups are %s",
        "on: daily at 09:45 UTC, in full every week" if backups else "off (no BACKUP_S3_URL)",
    )
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, lambda *_: stop.set())
    while not stop.is_set():
        service.step()
        stop.wait(30)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
