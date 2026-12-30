# 0024. The tables kept for good are backed up every day, off the server

- **Status:** accepted
- **Date:** 2026-12-23

## Context
Everything is on one disk, and the server has no backups of its own. The thin-books analysis
needs about a month of data that can't be fetched again: nobody hands out old order books. If
the disk dies in week four, the month starts over.

## Decision
**What:** the eight tables without a TTL ([ADR 0020](0020-kept-for-analysis.md)): hourly
liquidity, the books before markets end, trades, market events, names, gaps, and the two that
say how complete each day is. That's everything `pm.resolved_markets` reads, and it grows by under
3 GB a month. Not the detail that expires anyway: per-minute depth alone is about 18 GB at its 30
days ([ADR 0020](0020-kept-for-analysis.md)), nearly twice the free storage, and the analysis doesn't
read it.

**Where:** a private bucket at Backblaze B2. The first 10 GB are free, without a card, it speaks S3,
and it's another company than the server's.

**How:** ClickHouse's own `BACKUP`, every day at 09:45 UTC, when the feed is quietest: in full once
a week, and on the days between, what changed since that full one. ClickHouse compares files by
their content, so a day adds megabytes. It writes one zip file to its own disk, and a small service
(`pmrt.backup`) uploads that, in pieces of 64 MB. So a new backup is tried before anything leaves the
server, without paying for a download, and ClickHouse never sees the bucket's key.

**A backup counts only once it's proven:**
- **What's counted is what's backed up.** Each table is frozen first: a copy made of hard links, in
  an instant and without using disk. The sink goes on writing while the frozen copy is counted,
  fingerprinted (a hash over every row's values) and backed up.
- **Every backup is restored into a scratch database and compared,** table by table, before it's
  uploaded. The bucket checks each piece against its MD5 as it arrives.
- **Older backups are deleted only after that.** There's always one that's known to restore.
- **A server can't push out a backup that has more than it does.** These tables only grow, so if
  one has fewer rows than in the newest backup, the service stops and says so. Otherwise a new,
  empty server would replace the old one's data within a week.
- Its description, with every table's rows and fingerprint, is written last. A backup without one
  never finished, and is deleted before the next.

`BackupStale` warns after 26 hours without a new one. `restore-drill` in the Server workflow
downloads the newest backup into an empty, throwaway ClickHouse and compares it, so the proof that
the bucket's copy works is a run anyone can open. The first drill that worked brought back 1.5 million
rows, all eight tables the same, in 50 s
([51371998148](../../measurements/runs/51371998148.md)).

*Corrected on 2026-12-30:* this called it the first one, and it was the third. The first failed: "there's no
complete backup to restore" ([51360432599](../../measurements/runs/51360432599.md)). It started while the
server's first backup was still being uploaded, a folder of small files that took 8 minutes. The second
(51362978765) was cancelled before it began, and a backup was made one file before the third.

## Alternatives
- **`BACKUP` straight to S3:** ClickHouse can, but trying each backup would mean downloading it
  again, and the key would have to be in ClickHouse's configuration or its queries.
- **A folder of files, which is what `BACKUP` writes by default.** It began that way. The server's
  first backup was 93 MB in so many small files that uploading them took 462 of its 489 seconds
  ([measured](../../measurements/2026-12-23-first-backup.json)). Every file is also a download when
  it's restored, and a free account gets 2,500 of those a day.
- **The provider's Auto Backup:** a daily image of the whole server, for a fee every month, at the
  same company, and it can't be tried without overwriting the server.
- **Parquet files, one per table and day:** any tool can read them. But it would be our own format for
  what `BACKUP` already does: definitions, checksums, restoring.
- **`clickhouse-backup`:** one more program with access to the data directory, for a schedule and a
  retention rule.
- **Letting the bucket expire old files:** if the server died, the bucket would delete the last good
  backup some weeks later.
- **Cloudflare R2:** also 10 GB free, but it wants a payment method first.

## Consequences
- Losing the server costs what came after the last 09:45: at most a day, plus the detail tables.
- Backups go back a week at most, so a mistake in the data has to be noticed within one.
- The server's disk keeps the same backups as the bucket, since the next one builds on the week's
  full one: about as much again as the kept tables, twice that while a new full one is made.
- With a full copy, two days of changes, and for some minutes each week a second full copy, the free
  10 GB last until about seven weeks of data, and less with the markets added since
  ([ADR 0033](0033-soccer-totals-and-spreads.md)). After that it's about 0.7 cents per GB a month.
- An account without a card stops there: uploads fail, and the alert says so. It can also download only
  1 GB a day. The newest backup had 0.55 GB on December 30 and gets 0.08 a day, so it's bigger than that from about
  January 5 on ([52862997594](../../measurements/runs/52862997594.md)). *Changed on
  2026-12-29:* this account has a card now, and may cost up to $1 a day for storage and $1 for
  downloads. That's far more than it needs, and still a limit. Downloads cost nothing up to three
  times what's stored.
- The key can delete what it wrote, since old backups have to go. So whoever gets into the server
  gets its backups too: this is against a dead disk, not an intruder.
