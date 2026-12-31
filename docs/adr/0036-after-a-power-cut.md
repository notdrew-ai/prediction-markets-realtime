# 0036. A power cut loses nothing that the broker has

- **Status:** accepted; adds to [ADR 0004](0004-broker.md) and [ADR 0006](0006-delivery-and-dedup.md)
- **Date:** 2026-12-28

## Context
When a server loses power, everything is gone that wasn't on its disk yet. Every row can be made again from
the raw topic, so two things have to hold. What the broker has answered for must be on the disk. And what's
lost behind the broker must be asked for again. Neither was true.

**The broker answered from memory.** Redpanda's Docker image starts in
[development mode](https://docs.redpanda.com/current/reference/rpk/rpk-redpanda/rpk-redpanda-mode/), which
answers once a message is in memory and doesn't wait for the disk (`fsync`). I had taken the opposite for
granted. The chaos test showed it as soon as it killed Redpanda with `kill -9` instead of stopping it
([52372858736](../../measurements/runs/52372858736.md)). The store had 58 rows from a message that the raw
topic didn't have any more. And capture stood still: once a message is missing, its Kafka client never sends
again, and nothing started a new one. Killed 20 times in the middle of a stream of messages, the broker lost one
that it had answered for in 12 of them, and each time the client gave up for good
([52381011625](../../measurements/runs/52381011625.md)).

**ClickHouse answers an insert before its rows are on the disk** too: it writes them to files, and the kernel puts
those on the disk within half a minute or so. The sink takes the answer and commits its offsets. After a power
cut the last rows are gone, by the offsets they were stored, and nothing asks for them again. If only the process
crashes nothing is lost, since the kernel still has what it wrote.

There's a second way to lose rows, and those can be old ones. ClickHouse merges its files into larger ones
all the time and doesn't force those to the disk either. If the merged file is lost, the rows are only in
the files it was made of.

## Decision
- **Redpanda puts a message on the disk before it answers** (`--unsafe-bypass-fsync=false` and
  `write_caching_default=false`). Killed 20 times like that it lost nothing, and the client went on
  (52381011625 above). Nor did it with topics made in the development mode, like the server's
  ([52397409735](../../measurements/runs/52397409735.md)). The rest of that mode stays: without it Redpanda
  enforces a minimum of memory that this server doesn't have to spare.
- **Capture stops when its Kafka client has given up,** and Docker starts it again with a new one. Until now it
  went on for good, with one connection after the other failing.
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

## What it costs
On a GitHub runner the broker answers half of the messages within 6.4 ms instead of 6.0, and 90% within 7.0
instead of 6.4 (52381011625). With the whole platform on that disk, 99% of what capture received was with the
broker after 0.43 s in the slower of two runs (52382752324 below), instead of 0.10
([52367075343](../../measurements/runs/52367075343.md)). The server's disk takes 3.4 ms over a flush in the usual
minute and 23 in a slow one ([52313964864](../../measurements/runs/52313964864.md)). Neither capture nor the
normalizers stand still meanwhile ([ADR 0026](0026-commit-when-delivered.md),
[ADR 0027](0027-five-on-the-way.md)), and the goal is 5 s until every row is in the broker.

On the server it costs more than on the runners. In its first half hour with the broker writing first, at 10,400
messages a second, half of the answers took 36 ms and 1% over 0.87 s
([52615708075](../../measurements/runs/52615708075.md)). From memory it had been under 1 ms and 24 ms
([52606489133](../../measurements/runs/52606489133.md)). The disk does 62 flushes a second for it, at 7.6 ms each.
In the next 24 hours, half of the answers took 25 ms and 1% over 0.63 s, and 99% of what came in had all its rows in
the broker within 3.8 and 4.1 s ([52862053740](../../measurements/runs/52862053740.md)).

## The real one
*Added on 2026-12-31.* On December 31 at 01:18 UTC the server was switched off in the provider's panel, with the box "I
want a forced shutdown", and on again 20 seconds later. `status` says "without a shutdown before it"
([52877564074](../../measurements/runs/52877564074.md)). 24 seconds after the start all 14 services were up again, by
themselves. The connections were away for about a minute and a half ([52985895052](../../measurements/runs/52985895052.md)). The check
of the store from 01:10 to 01:45 UTC found no difference in 9.9 million rows
([52881953207](../../measurements/runs/52881953207.md)).

Without that box, the panel's Power Off is a clean shutdown ([52876394974](../../measurements/runs/52876394974.md)). That
had been the first try, 14 minutes earlier, and after that start something was missing:
[ADR 0041](0041-the-first-message-goes-alone.md).

The provider had done it before, on December 29 at 22:19 UTC: its restart for a security update had no shutdown before
it either ([52766530425](../../measurements/runs/52766530425.md)). I only saw that 16 hours later, and the check goes
back 6.

## Alternatives
- **`fsync_after_insert` in ClickHouse:** closes that gap at the source. ClickHouse's documentation advises
  against it, and the disk has the broker's flushes to do.
- **Going back on every start of the sink:** simpler, and it would need no file. But every deploy would store 15
  minutes again, some 3 million rows, while the normalizers catch up from their own restart. Those rows
  would look as if they'd taken up to 15 minutes to be stored (`_inserted`), which is how the platform's
  latency is measured. And a sink that keeps dying would move back each time, further than it gets.
- **The boot's id in each commit's metadata,** which needs no file either. My first version did that, and the
  integration test failed: the Kafka client for Python sends a zero byte at the end of it, which Redpanda refuses.
- **Committing half a minute late:** then every restart of the sink stores that half minute twice.

## Checked
The chaos test kills ClickHouse and Redpanda with `kill -9` now. A new step imitates the power cut: the sink
stops, every row that ClickHouse got in the last 5 minutes is deleted, and the sink starts as on a server that
has just booted. With two lanes on the live channel it ran twice:

| Run | Raw records | Rows deleted | Messages read again | In the end |
| --- | ---: | ---: | ---: | --- |
| [52382752324](../../measurements/runs/52382752324.md) | 8,610,719 | 979,888 | 2,456,554 | every table the same as a replay |
| [52382748942](../../measurements/runs/52382748942.md) | 8,448,518 | 938,403 | 2,522,353 | every table the same as a replay |

On December 29 the provider restarted the server without shutting it down ([ADR 0016](0016-paid-vps.md)). Everything
came back by itself, but I found out 16 hours later, and `verify` can only go over the last 6. So the real one is
still to come: the server is switched off hard, once, and the check ([ADR 0037](0037-the-daily-check.md)) goes over
the time around it.

## Consequences
- The hourly views' own tables (`pm.coverage_daily`, `pm.books_before_end`) don't come from a topic. Their next
  run writes what was lost again.
- A few minutes after a restart of the server, a query without `FINAL` can count rows twice, until ClickHouse
  has merged them.
- [ADR 0026](0026-commit-when-delivered.md) and [ADR 0027](0027-five-on-the-way.md) say that the broker answers once a
  request is on the disk. That's only true from here on.
