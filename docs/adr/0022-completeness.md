# 0022. How complete each day is, counted from the data itself

- **Status:** accepted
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
  minutes with data (of 1,440), gaps and their seconds from `pm.gaps`, the share of books out
  of date, and the rows stored in each table. It runs on one thread, since it goes over two
  days of rows on a host that's short of CPU. Both tables are kept for good; together they
  grow by about 3,000 small rows a day.
- **A gap starts with the last thing the connection received,** a frame or the answer to a
  `PING`, which capture's `closed` record says. Capture gives up on a silent connection only
  after half a minute, and gaps used to start there: the chaos test's network cut of 60 s was
  in the table as 34 gaps of 40 s on average
  ([51231681069](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51231681069)).
  Now that test checks that each connection's gap covers the whole cut.
- **If the connection had fallen behind, the gap starts that much earlier.** What came last may have
  happened half a minute before, and everything after it is lost with the connection. The server had
  about 100 of those a day, and the table said 2.6 seconds for each
  ([51707641155](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51707641155)): just the time to reconnect.
- **When a connection doesn't answer, the gap says what still arrived.** Before capture gives up on
  one, it asks the kernel when the last packet came. `nothing arrived`: the connection is dead.
  `packets not read`: capture was too slow. `but other frames`: the connection is behind, and the
  answer waits in line after old data.
- **Why updates come late is counted too:** the packets that came after a hole, because one before
  them got lost on the way, and the bytes that have arrived and wait for capture. If updates are late
  and neither is high, the delay is Polymarket's.
- **On the overview dashboard,** the last two weeks of it. And in public, when it's needed: an
  approved `data` run of the Server workflow prints the last week, next to the same gaps
  counted again from `pm.gaps` ([ADR 0018](0018-approved-deploys.md)).
- **Rows are counted per lane from the market,** not from a lane column in the big tables: a
  market's lane is the CRC-32 of its id modulo the lanes, in ClickHouse as in Python.

## Alternatives
- **Counting in the normalizer only:** it knows what it published, not what was stored.
- **A lane column in every table:** a schema change on the biggest tables for one count a day.
- **A job outside ClickHouse:** one more service to run and watch. ClickHouse already refreshes
  a view every hour (ADR 0020), and `HourlyViewsFailing` watches both.

## Consequences
- A gap counts on the day it began, even if it ended the next one.
- The books of a connection that went silent count as out of date only from when capture gives
  up on it, up to 40 s later. The gap itself has the right start.
- "Rows stored" counts rows as they are, so rows delivered twice after a crash count twice
  until ClickHouse merges them. The replay check is what proves there are no duplicates.
- To leave incomplete hours out of an analysis, join on `pm.coverage_1m` (the lane) or on
  `synced` in `pm.liquidity_1h` (the token).
