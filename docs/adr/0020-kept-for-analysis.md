# 0020. Hourly liquidity and the books before a market ends are kept for good

- **Status:** accepted (replaces the retention in [ADR 0003](0003-store-derived-data.md))
- **Date:** 2026-12-22

## Context
The thin-books analysis compares each soccer "Will X win?" market's book from about a week
before kickoff with the result, once there's a month of data. By then most of what it needs
would have expired: top of book was kept 21 days, 15-minute books 14, per-minute depth 60.

Keeping those longer doesn't fit either. At the rates of the host's first 8 hours
([measured](../../measurements/2026-12-22-host-storage.json)), the retention we had was
heading for 87% of the disk, past the critical alert at 85%.

## Decision
**Three things that never expire:**
- **`pm.liquidity_1h`:** every token's book on the hour, changed or not: best prices, mid,
  spread, size within 1, 5 and 10 cents, dollars within 5, the price its market last traded
  at (see below), and the token's trades and volume since the row before. `synced` is false
  if its connection was down then. The normalizer writes it with the quarter-hour books, so
  a replay checks it like every other table.
- **`pm.books_before_end`:** the full 15-minute book from 7, 6 and 3 days and 24 hours
  before each market's scheduled end. ClickHouse copies them out of `pm.books_15m` every
  hour (a refreshable materialized view), looking 14 days back, so a missed run or a match
  that was moved is made up for by the next one. It does that on one thread, to leave the
  pipeline its cores.
- **`pm.resolved_markets`:** the one query. For every resolved market, both outcomes at the
  four times: the hourly numbers, the full book, the price Polymarket showed (the midpoint,
  or the last trade when the spread is over 10 cents or a side is empty), and what it paid
  ([ADR 0029](0029-results-from-the-listing.md)). It reads only tables that never expire.

**The last trade price comes from the trades.** A snapshot has one too, but it's one number for
both outcomes, in the terms of either: after a trade at 40 cents both might say 0.40, or both
0.60 ([measured](../../measurements/2026-12-22-last-trade-price.json): 40 and 37 of 78
markets). So the normalizer follows each market's trades and gives both outcomes that price in
their own terms, with its time. Until it has seen a trade it uses the price in the market
listing, which was always in the first outcome's terms, and absent for markets that never
traded. `last_trade_ts` is empty for those.

**And less of the rest,** so it fits:

| | Before | Now | Then uses, busy evenings included |
| --- | --- | --- | --- |
| Top of book | 21 days | 21 days | 38 GB |
| Per-minute depth | 60 days | 30 days | 18 GB |
| 15-minute books | 14 days | 14 days | 4 GB |
| Raw topic | 6 hours, 40 GiB at most | the same | 35 GB |
| Derived topics | 24 hours | 12 hours | 21 GB |
| ClickHouse's logs about itself | 30 days, 0.6 GB a day | off | 0 |
| System, images, Prometheus | | | 17 GB |
| **Total of 206.9 GB** | **180 GB, 87%** | | **133 GB, 64%** |

The totals are estimates: the first 8 hours' rates, times 1.25 for busier evenings (2 for
the raw topic, 1.7 for the derived ones, which hold only the last hours). The disk alerts are
at 70% and 85%.

*Corrected on 2026-12-30:* I had taken this for the level at which the disk stays. It can't stay at one, because what's
kept never expires, and neither does its copy: the backups of the last week are on the same disk
([ADR 0024](0024-backups.md)).

On December 30 the disk had 62 GB on it ([52862997594](../../measurements/runs/52862997594.md)). At that day's rates, what
expires grows by another 32 GB until late January, and then stays. What's kept grows by 2.4 GB a month, and its copy by as
much. So it's about 100 GB at the end of January, and the alert at 70% rings around November 2027.

## Alternatives
- **An hourly rollup inside ClickHouse,** from the 15-minute books: they stop at 50 levels a
  side, and a market priced in tenths of a cent can have 100 within 10 cents, so its depth
  would come out short. They also don't carry the last trade price.
- **The normalizer picks the books before the end:** when a match is moved it couldn't go
  back for the book of the new time. A query over the last 14 days can.
- **Longer retention everywhere:** two months of 15-minute books alone would be 17 GB, for
  four rows per market that matter.

## Consequences
- The kept tables grow by under 3 GB a month.
- After five and a half days, on the evening of 2026-12-27, 57.8 GB of the disk were in use
  ([52313964864](../../measurements/runs/52313964864.md)). The estimates above allow 88 by then.
- They still answer quickly after a month. On five weeks of made-up rows at the server's rates, with
  the server's memory limit, the one query took 5.6 seconds and 0.6 GB for all 122,500 resolved markets
  ([51719888483](../../measurements/runs/51719888483.md),
  [saved](../../measurements/2026-12-25-a-month-of-rows.json)). The hourly copy looks for a few hundred
  books among two weeks of them, 40 million. It used to read them all, on every core for 5.5 seconds.
  Now it reads their keys first, on one core for 8.
- Three quarters of soccer's match markets are listed less than 7.0 days before kickoff
  ([ADR 0019](0019-soccer-from-listing.md)), so for them the 7-day columns are empty and the
  6-day ones are the earliest.
- The hourly rows start when this is deployed. Hours before that can be rebuilt from
  `pm.books_15m` until those books expire.
- An alert warns when ClickHouse's hourly copy has been failing for hours (HourlyViewsFailing);
  there are 14 days to fix it.
- A sink outage of more than 12 hours would now lose derived rows (24 before). The phone
  rings after 10 minutes of one.
