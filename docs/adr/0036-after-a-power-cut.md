# 0036. After a restart of the server the sink reads the last 15 minutes again

- **Status:** accepted; adds to [ADR 0006](0006-delivery-and-dedup.md)
- **Date:** 2026-12-29

## Context
ClickHouse answers an insert before its rows are on the disk: it writes them to files, and the kernel
puts those on the disk within half a minute or so. The sink takes the answer and commits its offsets,
which Redpanda does put on the disk before it answers. So if the server loses power, the last rows are
gone, by the offsets they were stored, and nothing asks for them again. A process that crashes loses
nothing, since the kernel still has what it wrote.

The chaos test never saw this. It only stopped ClickHouse and Redpanda politely.

There's a second way to lose rows, and those can be old ones. ClickHouse merges its files into larger ones
all the time and doesn't force those to the disk either. If the merged file is lost, the rows are only in
the files it was made of.

## Decision
- **The first time the sink starts after the server did, it moves its offsets 15 minutes back** and reads
  those messages again (`src/pmrt/sink/rewind.py`). The tables keep one of each row, so what was there already
  changes nothing.
- **A file says for which boot that has been done:** the kernel has a new id for each one. It's written after the
  offsets have been moved, so a sink that dies in between does it again, and one that dies later goes on from
  where it got to.
- **15 minutes before the newest message it had committed,** not before now: the server may have been off
  for hours. The topics keep 12. If the sink can't look that up it stops, and Docker starts it again.
- **ClickHouse keeps the files a merge read for 8 minutes,** and when it starts it sets aside however many
  broken files it finds. By default it refuses to load a table with over 100 of them, or over 1 GB
  (`docker/clickhouse/low-memory.xml`).

## Why 15 minutes
The rows at risk were inserted in the last half minute. The messages they came from are older than that when
the sink is catching up: it reads at most about ten times as fast as rows come in, so half a minute of
inserts is up to 5 minutes of messages. 15 leaves room.

## Alternatives
- **On every start of the sink:** simpler, and it would need no file. But every deploy would store 15
  minutes again, some 3 million rows, while the normalizers catch up from their own restart. Those rows
  would look as if they'd taken up to 15 minutes to be stored (`_inserted`), which is how the platform's
  latency is measured. And a sink that keeps dying would move back each time, further than it gets.
- **The boot's id in each commit's metadata,** which needs no file either. My first version did that, and the
  integration test failed: the Kafka client for Python sends a zero byte at the end of it, which Redpanda refuses.
- **`fsync_after_insert`:** closes the gap at the source. ClickHouse's documentation advises against it,
  and this server's disk is busy with Redpanda's flushes already
  ([ADR 0027](0027-five-on-the-way.md)).
- **Committing half a minute late:** then every restart of the sink stores that half minute twice.

## Checked
The chaos test does it with two lanes on live data ([52367075343](../../measurements/runs/52367075343.md)). The
sink stopped, and the 717,593 rows that ClickHouse had got in the last 5 minutes were deleted, with their offsets
already committed. The sink started as after a restart of the server and read 2.6 million messages again. At the
end every table had exactly the rows that a replay of the 6.7 million raw records gives. ClickHouse and Redpanda
are killed with `kill -9` in that test too, not stopped.

## Consequences
- The hourly views' own tables (`pm.coverage_daily`, `pm.books_before_end`) don't come from a topic. Their next
  run writes what was lost again.
- A few minutes after a restart of the server, a query without `FINAL` can count rows twice, until ClickHouse
  has merged them.
