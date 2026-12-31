# 0022. How complete each day is, counted from the data itself

- **Status:** accepted; how lost time is counted is in [ADR 0039](0039-lost-time.md) now
- **Date:** 2026-12-23

## Context
An analysis has to know which hours to trust. `pm.gaps` lists every connection that closed
and every update missed, but not how much of a day each lane covered, or whether a table is
short of rows. Prometheus knows more, but it forgets after 15 days and isn't next to the data.

## Decision
- **`pm.coverage_1m`:** the normalizer writes one row per lane and minute, by the time capture
  received the frames: how many there were, how many books it keeps, and how many of those were
  out of date (their connection closed, no new snapshot yet). A minute without frames has no
  row. It comes from the raw topic like every other table, so the replay check covers it.
- **`pm.coverage_daily`:** ClickHouse adds it up every hour, for today and yesterday, per lane:
  the frames, the gaps that began that day, and the rows stored in each table. It runs on one thread,
  since it goes over two days of rows on a host that's short of CPU. Both tables are kept for good;
  together they grow by about 3,000 small rows a day.
- **How much of a day was lost** is counted from `pm.gaps` ([ADR 0039](0039-lost-time.md)). At first it was
  counted by the minute, which hid most of it.
- **A gap starts with the last thing the connection received,** a frame or the answer to a
  `PING`, which capture's `closed` record says. Capture gives up on a silent connection only
  after half a minute, and gaps used to start there: the chaos test's network cut of 60 s was
  in the table as 34 gaps of 40 s on average
  ([51231681069](../../measurements/runs/51231681069.md)).
  Now that test checks that each connection's gap covers the whole cut.
- **If the connection had fallen behind, the gap starts that much earlier.** What came last may have
  happened half a minute before, and everything after it is lost with the connection. The server had
  about 100 of those a day, and the table said 2.6 seconds for each
  ([51707641155](../../measurements/runs/51707641155.md)): just the time to reconnect.
  Now it says 47 ([51803638592](../../measurements/runs/51803638592.md)), so those
  connections were about 45 seconds late.
- **When a connection doesn't answer, the gap says what still arrived.** Before capture gives up on
  one, it asks the kernel when the last packet came. `nothing arrived`: the connection is dead.
  `packets not read`: capture was too slow. `but other frames`: the connection is behind, and the
  answer waits in line after old data.
- **Why updates come late is counted too:** the packets that came after a hole, because one before
  them got lost on the way, and the bytes that have arrived and wait for capture. If updates are late
  and neither is high, the delay is Polymarket's.
- **On the overview dashboard,** the last two weeks of it. And in public, when it's needed: an
  approved `data` run of the Server workflow prints it ([ADR 0018](0018-approved-deploys.md)).
- **Rows are counted per lane from the market,** not from a lane column in the big tables: a
  market's lane is the CRC-32 of its id modulo the lanes, in ClickHouse as in Python.

## What it shows
The days so far are in [ADR 0039](0039-lost-time.md). *Corrected on 2026-12-30:* here was a table that said the
books were out of date for 0.006 to 0.023% of December 26 and 27, and that both days had data in all of their
1,440 minutes. And it said that each day's gaps equal the ones in `pm.gaps`, as if that were a check. They're
counted from that table, so they always will. The check is the daily one, which replays what came in
([ADR 0037](0037-the-daily-check.md)).

**When `packets not read` happened.** It means that capture was too slow, so each one needs a reason. From December 23
to 28 there were 8 ([52766979760](../../measurements/runs/52766979760.md)). Seven came in the same second, 13:35:31 UTC on December 25,
while the provider was moving the server to another machine ([ADR 0016](0016-paid-vps.md)). The eighth was at 03:05
UTC on December 27, an evening with 3.4 of the 6 cores on average and 2.2 at worst
([52180230515](../../measurements/runs/52180230515.md)). On December 29 five more came between 19:01 and 20:04 UTC
([52769029788](../../measurements/runs/52769029788.md)), when it was 2.7 to 2.9 ([52769449905](../../measurements/runs/52769449905.md)). So capture is only
too slow when the server doesn't get its CPU time.

## Alternatives
- **Counting in the normalizer only:** it knows what it published, not what was stored.
- **A lane column in every table:** a schema change on the biggest tables for one count a day.
- **A job outside ClickHouse:** one more service to run and watch. ClickHouse already refreshes
  a view every hour (ADR 0020), and `HourlyViewsFailing` watches both.

## Consequences
- A gap counts on the day it began, even if it ended the next one.
- "Rows stored" counts rows as they are, so rows delivered twice after a crash count twice
  until ClickHouse merges them. The replay check is what proves there are no duplicates.
- To leave incomplete hours out of an analysis, join on `pm.coverage_1m` (the lane) or on
  `synced` in `pm.liquidity_1h` (the token).
