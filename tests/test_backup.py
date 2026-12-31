"""Backups: when one is due, what it takes for one to count, and what may be deleted."""

from __future__ import annotations

import base64
import hashlib
import io
import re
from pathlib import Path

import orjson
import pytest
import yaml
from prometheus_client import CollectorRegistry

from pmrt import backup as b
from pmrt.sink.clickhouse import InsertError, schema_statements

ROOT = Path(__file__).resolve().parents[1]
DAY = 86_400
MONDAY = 1_797_811_200  # 2026-12-21 00:00 UTC
AT = MONDAY + b.DAILY_AT


def full(day: float, **more) -> b.Backup:
    taken = AT + day * DAY
    return b.Backup(b.utc(taken, "%Y-%m-%dT%H%M%SZ-full"), None, taken, **{"pieces": 1, **more})


def daily(day: float, base: b.Backup, **more) -> b.Backup:
    taken = AT + day * DAY
    return b.Backup(b.utc(taken, "%Y-%m-%dT%H%M%SZ"), base.name, taken, **{"pieces": 1, **more})


def test_every_table_without_a_ttl_is_backed_up():
    tables = {
        match.group(1): "TTL" in statement
        for statement in schema_statements()
        if (match := re.match(r"CREATE TABLE IF NOT EXISTS pm\.(\w+)", statement))
    }
    assert set(b.KEPT) == {table for table, expires in tables.items() if not expires}
    assert {table for table, expires in tables.items() if expires} == {"tob", "depth_1m", "books_15m"}


@pytest.mark.parametrize(
    ("backups", "day", "want"),
    [
        ([], 0, "full"),  # the first one, at whatever time of day
        ([full(0)], 0.9, None),  # tomorrow's slot hasn't come
        ([full(0)], 1, "daily"),
        ([full(0.5)], 1, "daily"),
        ([full(0), daily(3, full(0))], 3.9, None),
        ([full(0), daily(3, full(0))], 5.2, "daily"),  # the server was off on day 4: one is enough
        ([full(0), daily(6, full(0))], 7, "full"),
        ([full(0.001), daily(6, full(0.001))], 7, "full"),  # last week's began a moment after 09:45
        ([full(0.6), daily(6, full(0.6))], 7, "daily"),  # a first one from the evening: full on day 8
        ([full(0.6), daily(7, full(0.6))], 8, "full"),
    ],
)
def test_one_a_day_and_a_full_one_a_week(backups, day, want):
    assert b.due(AT + day * DAY, backups) == want


def test_what_a_new_backup_makes_useless():
    old, new = full(0), full(7)
    week = [old, *(daily(d, old) for d in range(1, 7))]
    # In the week: the full one and the last two dailies, which hold all that came before them
    assert b.outdated(week) == week[1:5]
    # A new full one: everything before it
    assert b.outdated([old, week[5], week[6], new]) == [old, week[5], week[6]]
    assert b.outdated([new]) == []


def test_a_description_keeps_64_bit_fingerprints_exactly():
    backup = daily(1, full(0), bytes=5, tables={"trades": (3, 2**64 - 1)})
    assert b.Backup.from_json(backup.to_json()) == backup


# --- one backup, step by step ---------------------------------------------------------------


class FakeStore:
    def __init__(self, *backups: b.Backup, stray: tuple[str, ...] = ()) -> None:
        self.complete = {x.name: x for x in backups}
        self.stray = set(stray)
        self.removed: list[str] = []
        self.files: dict[str, str] = {}
        self.downloaded: list[str] = []

    def backups(self) -> list[b.Backup]:
        return sorted(self.complete.values(), key=lambda x: x.taken)

    def unfinished(self, complete: list[b.Backup]) -> set[str]:
        return set(self.stray)

    def size(self) -> int:
        return 7

    def upload(self, name: str, file: Path) -> int:
        self.files[name] = file.read_text()
        return 1

    def download(self, backup: b.Backup, file: Path) -> None:
        self.downloaded.append(backup.name)
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_bytes(b"-" * backup.bytes)

    def add(self, backup: b.Backup) -> None:
        self.complete[backup.name] = backup

    def remove(self, name: str) -> None:
        self.removed.append(name)
        self.stray.discard(name)
        self.complete.pop(name, None)


class FakeClickHouse:
    """Answers what backup.py asks: the rows of each database, and how a BACKUP or RESTORE ends."""

    def __init__(self, live: int, restored: int | None = None, ends: str = "") -> None:
        self.local: Path | None = None
        self.rows = {"pm": live, b.FROZEN: live, b.SCRATCH: live if restored is None else restored}
        self.ends = ends
        self.said: list[str] = []
        self.polls, self.done = 0, ""

    def query(self, sql: str) -> str:
        self.said.append(sql)
        if sql.startswith(("BACKUP", "RESTORE")):
            self.polls, self.done = 0, "RESTORED" if sql.startswith("RESTORE") else "BACKUP_CREATED"
            if match := re.search(r" TO File\('([^']+)'\)", sql):
                self.local.mkdir(parents=True, exist_ok=True)
                (self.local / match.group(1)).write_text("the zip")
            return "the-id\tCREATING_BACKUP\n"
        if "system.backups" in sql:
            self.polls += 1  # the first look finds it running
            status = self.ends or (self.done if self.polls > 1 else "CREATING_BACKUP")
            error = "Code: 243. No space left (NOT_ENOUGH_SPACE)" if self.ends else ""
            return orjson.dumps({"status": status, "error": error, "query_id": "q"}).decode()
        if match := re.search(r"FROM (\w+)\.\w+ FINAL", sql):
            return f'{{"rows": {self.rows[match.group(1)]}, "fingerprint": 1}}'
        return ""

    def load_columns(self) -> None:
        pass

    def index(self, start: str) -> int:
        return next(i for i, sql in enumerate(self.said) if sql.startswith(start))


@pytest.fixture
def backups(tmp_path):
    """Backups on a disk that has all of the bucket's, as the server's does."""

    def make(clickhouse: FakeClickHouse, store: FakeStore, on_disk: bool = True, **options) -> b.Backups:
        clickhouse.local = tmp_path / "backups"
        for name in store.complete if on_disk else ():
            clickhouse.local.mkdir(parents=True, exist_ok=True)
            (clickhouse.local / f"{name}.zip").touch()
        return b.Backups(clickhouse, store, clickhouse.local, poll_s=0, **options)

    return make


def on_disk(clickhouse: FakeClickHouse) -> set[str]:
    return {path.name for path in clickhouse.local.iterdir()}


def same(rows: int) -> b.Tables:
    return {table: (rows, 1) for table in b.KEPT}


def test_a_backup_counts_only_once_it_was_restored_and_uploaded(backups):
    old = full(0, tables=same(10))
    store, clickhouse = FakeStore(old, daily(1, old, tables=same(11))), FakeClickHouse(live=12)
    added = []
    keep = store.add
    store.add = lambda backup: (added.append((dict(store.files), list(store.removed))), keep(backup))
    backup = backups(clickhouse, store).take(full=True, now=AT + 7 * DAY)
    assert (backup.name, backup.base, backup.bytes) == ("2026-12-28T094500Z-full", None, 7)
    assert backup.tables == same(12) and clickhouse.index("BACKUP") < clickhouse.index("RESTORE")
    # When its description was written, its file was there and nothing had been deleted
    assert added == [({backup.name: "the zip"}, [])]
    # Then the older ones went, from the bucket and from the disk
    assert store.backups() == [backup] and on_disk(clickhouse) == {f"{backup.name}.zip"}
    # What's backed up is hard links to every table, under the tables' own names
    assert sum(sql.startswith(f"CREATE TABLE {b.FROZEN}.") for sql in clickhouse.said) == len(b.KEPT)
    assert f"TABLE {b.FROZEN}.trades AS pm.trades" in clickhouse.said[clickhouse.index("BACKUP")]
    # Both of its databases are dropped at the end
    assert clickhouse.said[-1] == f"DROP DATABASE IF EXISTS {b.SCRATCH} SYNC"
    assert f"DROP DATABASE IF EXISTS {b.FROZEN} SYNC" in clickhouse.said[clickhouse.index("BACKUP") :]


def test_a_daily_one_adds_to_the_weeks_full_one(backups):
    base = full(0, tables=same(10))
    store, clickhouse = FakeStore(base), FakeClickHouse(live=10)
    backup = backups(clickhouse, store).take(full=False, now=AT + DAY)
    assert backup.base == base.name and store.backups() == [base, backup] and store.removed == []
    assert f"base_backup = File('{base.name}.zip')" in clickhouse.said[clickhouse.index("BACKUP")]


def test_without_the_full_one_on_its_disk_it_takes_a_new_full_one(backups):
    store = FakeStore(full(0, tables=same(10)))
    backup = backups(FakeClickHouse(live=10), store, on_disk=False).take(full=False, now=AT + DAY)
    assert backup.base is None and store.backups() == [backup]


def test_one_that_restores_to_something_else_is_thrown_away_and_the_old_ones_stay(backups):
    old = full(0, tables=same(10))
    store, clickhouse = FakeStore(old), FakeClickHouse(live=12, restored=11)
    with pytest.raises(b.BackupError, match=r"doesn't restore to what was backed up.*11 rows instead of 12"):
        backups(clickhouse, store).take(full=True, now=AT + 7 * DAY)
    assert store.backups() == [old] and store.files == {} and on_disk(clickhouse) == {f"{old.name}.zip"}


def test_a_server_with_fewer_rows_than_the_backup_never_replaces_it(backups):
    """A new server nothing was restored to, or one that lost a table."""
    old = full(0, tables=same(10))
    store, clickhouse = FakeStore(old), FakeClickHouse(live=9)
    with pytest.raises(b.BackupError, match=r"9 rows, and 10 in the newest backup.*Restore first"):
        backups(clickhouse, store).take(full=True, now=AT + 7 * DAY)
    assert store.backups() == [old] and not any(sql.startswith("BACKUP") for sql in clickhouse.said)


def test_what_a_crash_left_is_deleted_before_the_next_one(backups):
    in_the_bucket, on_the_disk = "2026-12-19T094500Z-full", "2026-12-20T094500Z"
    arriving = "2026-12-21T094500Z"  # a restore's download
    old_kind = "2026-12-18T094500Z-full"  # a folder of files, before a backup was one file
    store, clickhouse = FakeStore(stray=(in_the_bucket, old_kind)), FakeClickHouse(live=1)
    service = backups(clickhouse, store)
    (clickhouse.local / old_kind / "data").mkdir(parents=True)
    for name in (f"{on_the_disk}.zip", f"{arriving}.part", "somebody-elses.zip"):
        (clickhouse.local / name).touch()
    backup = service.take(full=True, now=AT)
    assert set(store.removed) == {in_the_bucket, on_the_disk, arriving, old_kind}
    assert on_disk(clickhouse) == {f"{backup.name}.zip", "somebody-elses.zip"}


def test_nothing_else_in_the_bucket_is_read_or_deleted(monkeypatch):
    store = b.Store("https://s3.example.com/the-bucket/pmrt", "us-test-005", "key", "secret")
    assert (store.bucket, store.folder) == ("the-bucket", "pmrt/")
    done, cut_off = full(0, tables=same(1)), "2026-12-20T094500Z"
    keys = [f"{done.name}.json", f"{done.name}/00001", f"{cut_off}/00001", "photos/cat.jpg", "notes.json"]
    monkeypatch.setattr(store, "_keys", lambda start="": iter([(key, 1) for key in keys]))
    body = type("Body", (), {"read": lambda self: done.to_json()})()
    asked = []
    monkeypatch.setattr(store.s3, "get_object", lambda **what: asked.append(what["Key"]) or {"Body": body})
    assert store.backups() == [done] and asked == [f"pmrt/{done.name}.json"]
    assert store.unfinished([done]) == {cut_off}


def test_a_file_travels_in_pieces_and_counts_only_when_all_of_it_arrived(monkeypatch, tmp_path):
    store = b.Store("https://s3.example.com/the-bucket", "us-test-005", "key", "secret")
    bucket = {}

    def put(Bucket, Key, Body, ContentMD5):  # noqa: N803 (S3's names)
        assert base64.b64decode(ContentMD5) == hashlib.md5(Body, usedforsecurity=False).digest()
        bucket[Key] = Body

    monkeypatch.setattr(store.s3, "put_object", put)
    monkeypatch.setattr(store.s3, "get_object", lambda Bucket, Key: {"Body": io.BytesIO(bucket[Key])})  # noqa: N803
    monkeypatch.setattr(b, "PIECE", 4)
    (tmp_path / "it.zip").write_bytes(b"0123456789")
    backup = full(0)
    backup.pieces = store.upload(backup.name, tmp_path / "it.zip")
    pieces = {"00001": b"0123", "00002": b"4567", "00003": b"89"}
    assert bucket == {f"{backup.name}/{n}": piece for n, piece in pieces.items()}
    copy = tmp_path / "elsewhere" / f"{backup.name}.zip"
    store.download(backup, copy)
    assert copy.read_bytes() == b"0123456789" and [p.name for p in copy.parent.iterdir()] == [copy.name]
    # One is missing: what did arrive isn't taken for the backup
    copy.unlink()
    del bucket[f"{backup.name}/00003"]
    with pytest.raises(KeyError):
        store.download(backup, copy)
    assert not copy.exists()


def test_a_backup_from_before_they_were_one_file_doesnt_count(monkeypatch):
    store = b.Store("https://s3.example.com/the-bucket", "us-test-005", "key", "secret")
    old = orjson.loads(full(0, tables=same(1)).to_json())
    del old["pieces"]  # its description didn't say
    keys = [(f"{old['name']}.json", 1), (f"{old['name']}/data/a.bin", 1)]
    monkeypatch.setattr(store, "_keys", lambda start="": iter(keys))
    monkeypatch.setattr(store.s3, "get_object", lambda **_: {"Body": io.BytesIO(orjson.dumps(old))})
    assert store.backups() == [] and store.unfinished([]) == {old["name"]}  # so the next one deletes it


def test_a_stop_cancels_the_backup_in_clickhouse(backups):
    clickhouse, store = FakeClickHouse(live=1), FakeStore()
    with pytest.raises(b.BackupError, match="stopped"):
        backups(clickhouse, store, should_stop=lambda: True).take(full=True, now=AT)
    assert "KILL QUERY WHERE query_id = 'q' SYNC" in clickhouse.said and store.backups() == []


def test_a_restore_compares_first_then_adds_to_whats_there(backups):
    base = full(0, tables=same(10), bytes=70)
    newest = daily(1, base, tables=same(12), bytes=5)
    store, clickhouse = FakeStore(base, newest), FakeClickHouse(live=12)
    assert backups(clickhouse, store, on_disk=False).restore() == (newest, same(12), 75)
    assert store.downloaded == [base.name, newest.name]
    assert clickhouse.index("CREATE DATABASE IF NOT EXISTS pm") < clickhouse.index("RESTORE")
    assert clickhouse.index("RESTORE") < clickhouse.index("ALTER TABLE pm.trades ATTACH PARTITION ALL")
    # What's on the disk isn't downloaded again
    assert backups(clickhouse, store, on_disk=False).restore()[2] == 0 and len(store.downloaded) == 2
    with pytest.raises(b.BackupError, match="no complete backup"):
        backups(clickhouse, FakeStore()).restore()
    with pytest.raises(b.BackupError, match=f"adds to {base.name}, which isn't in the bucket"):
        backups(clickhouse, FakeStore(newest)).restore()


def test_the_restores_report_says_what_is_the_same(capsys):
    backup = full(0, tables=same(10))
    assert b.print_restored(backup, same(10), 1_234_567_890)
    said = capsys.readouterr().out
    assert "Every table is the same" in said and "(a full one), 1,234.6 MB from the bucket." in said
    assert b.print_restored(backup, same(10) | {"trades": (12, 5)}, 0)
    said = capsys.readouterr().out
    assert "rows of this server's own" in said and "Every table is the same" not in said
    assert not b.print_restored(backup, same(10) | {"trades": (9, 5)}, 0)
    assert "ROWS MISSING" in capsys.readouterr().out


# --- the service ------------------------------------------------------------------------------


def metrics(service: b.Service) -> dict[str, float]:
    registry = CollectorRegistry()
    registry.register(service)
    return {s.name: s.value for metric in registry.collect() for s in metric.samples}


def test_a_failure_waits_half_an_hour_and_the_newest_backup_stays_in_the_metrics(backups):
    old = full(0, tables=same(10))
    store, clickhouse = FakeStore(old), FakeClickHouse(live=10, ends="BACKUP_FAILED")
    now = [AT + 60.0]
    service = b.Service(backups(clickhouse, store), clock=lambda: now[0])
    service.step()
    assert metrics(service)["pmrt_backup_newest_timestamp_seconds"] == old.taken and service.failed == 0
    now[0] = AT + DAY
    service.step()
    got = metrics(service)
    assert got["pmrt_backup_failed_total"] == 1 and got["pmrt_backup_newest_timestamp_seconds"] == old.taken
    clickhouse.ends = ""
    now[0] += b.RETRY_S[0] - 1
    service.step()
    assert service.taken == 0
    now[0] += 1
    service.step()
    got = metrics(service)
    assert (got["pmrt_backup_taken_total"], got["pmrt_backup_newest_timestamp_seconds"]) == (1, now[0])
    assert got["pmrt_backup_full_timestamp_seconds"] == old.taken and got["pmrt_backup_stored_bytes"] == 7


def test_each_failure_in_a_row_waits_longer(backups):
    now = [AT]
    service = b.Service(
        backups(FakeClickHouse(live=1, ends="BACKUP_FAILED"), FakeStore()), clock=lambda: now[0]
    )
    waits = []
    for _ in range(6):
        service.step()
        waits.append((service.try_after - now[0]) / 3600)
        now[0] = service.try_after
    assert waits == [0.5, 1, 2, 4, 4, 4] and service.failed == 6


def test_without_a_bucket_it_does_nothing_and_says_so(monkeypatch, capsys):
    monkeypatch.delenv("BACKUP_S3_URL", raising=False)
    assert b.connect() is None
    service = b.Service(None)
    service.step()
    assert metrics(service)["pmrt_backup_on"] == 0 and service.failed == 0
    assert b.main(["now"]) == 1 and "BACKUP_S3_URL isn't set" in capsys.readouterr().out


def test_what_a_public_log_shows_of_an_error_names_no_address():
    class ClientError(Exception):
        response = {"Error": {"Code": "SignatureDoesNotMatch"}}  # noqa: RUF012 (as botocore's has it)

    refused = InsertError(500, "Code: 243. DB::Exception: /var/lib/clickhouse/x: no (NOT_ENOUGH_SPACE)")
    assert b.reason(refused) == "ClickHouse: NOT_ENOUGH_SPACE"
    assert b.reason(ClientError("https://s3.example.com")) == "ClientError (SignatureDoesNotMatch)"
    assert b.reason(OSError("https://s3.example.com")) == "OSError"
    assert b.reason(b.BackupError("tables that only grow")) == "tables that only grow"


def test_the_throwaway_clickhouse_is_the_same_version_as_the_real_one():
    services = yaml.safe_load((ROOT / "compose.yaml").read_text())["services"]
    fresh = yaml.safe_load((ROOT / "docker/restore.compose.yaml").read_text())["services"]["clickhouse-fresh"]
    assert fresh["image"] == services["clickhouse"]["image"] and "ports" not in fresh
