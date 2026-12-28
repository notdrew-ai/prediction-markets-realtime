# 0032. A deploy keeps away from the quarter hour

- **Status:** accepted (adds to [ADR 0018](0018-approved-deploys.md))
- **Date:** 2026-12-28

## Context
On every quarter hour the normalizer stores each token's book. On the hour it also writes the row that's
kept for good (`pm.liquidity_1h`), and marks whether the token's connection was up at that moment. A
deploy that restarts capture cuts every connection for about 40 seconds.

A deploy starts when I approve it on my phone, which can be any time. The one of 2026-12-24 began at
18:57 UTC, and every token's row for 19:00 says that its book wasn't live
([52313990294](../../measurements/runs/52313990294.md)). An analysis that only takes live books has lost
that hour for every market.

## Decision
- **`deploy.sh` builds the image first,** while everything still runs.
- **Then nothing restarts from 3 minutes before a quarter hour to 2 minutes after it.** A deploy that
  gets there in between waits, and says for how long. A rollback does the same.
- **The sink restarts first.** It adds a table's new column, so it has to be there before another
  service writes that column. A row with a column the sink doesn't know goes to the dead letters.

3 minutes are enough for the restart and for every connection to have its books again. 2 minutes after,
the rows are written: the normalizer does that 35 to 55 seconds after the boundary
([ADR 0028](0028-after-the-slow-half-minute.md)).

## Alternatives
- **Approving at the right moment:** that's what went wrong.
- **One lane at a time:** still 40 seconds on every connection, for each half of the markets.

## Consequences
- A deploy can take up to 5 minutes longer.
- The restart for security updates, at 14:20 UTC, was already clear of it
  ([ADR 0023](0023-own-account.md)).
- A crash can still happen at any time. `synced` says which rows it spoiled.
