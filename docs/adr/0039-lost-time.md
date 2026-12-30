# 0039. Lost time is counted from the gaps, over all connections and the whole day

- **Status:** accepted; changes [ADR 0022](0022-completeness.md)
- **Date:** 2026-12-30

## Context
`pm.coverage_daily` said how complete a day was in two numbers, and both said too little:

- **"Books out of date",** 0.006 to 0.023% on December 26 and 27. The normalizer counted them at the end of each
  minute, in a row that a minute without frames doesn't get. So a connection that was cut and back within a
  minute mostly didn't count, and neither did the whole time that capture was down.
- **"Minutes with data",** 1,440 of 1,440 on December 26, though the server's own restart had cut every connection
  for about 110 seconds. Each of those minutes had a frame at its beginning or its end.

The seconds in `pm.gaps` said 0.10 to 0.14% for the same days
([52313990294](../../measurements/runs/52313990294.md)).

## Decision
**`pm.lost_time`,** a view with a row for each day and lane, counted from `pm.gaps`. That table has every time a
connection was cut, from the last thing it received until it was subscribed again, and it's kept for good.

- **Out of date** is the seconds of all gaps, of all the seconds of all connections: for how much of the day a book
  wasn't followed, on average. A gap over midnight counts on both days, on each for its part.
- **All down** is the seconds in which every connection of the lane was down at once, so it got nothing.
- **Cut for being behind** is the connections that had fallen so far behind that the answer to a `PING` was
  stuck in line behind old data.
- **Late** is the share of updates that came more than 5 seconds after Polymarket's own time on them. The
  normalizer writes how many into each minute's row of `pm.coverage_1m`, and how many connections there are.

**Before that,** only Prometheus counted those last two, and it forgets after 15 days. What it had is in the view
itself ([52766979760](../../measurements/runs/52766979760.md) and
[52769029788](../../measurements/runs/52769029788.md)).

It's a view and not columns of the daily table: its tables are kept, so it can be counted again whenever the way
to count changes, as it just did. `pm.coverage_daily` stays, for what can't be counted later: the rows of the
tables that expire. `measure` counts the same for any window (`lost_time`).

## What it shows
| Day (UTC) | Connections, by lane | Books out of date | Every connection down | Updates over 5 s late | What happened |
| --- | --- | --- | --- | --- | --- |
| 12-23 | 34, 34 | 1.02, 1.07% | 774, 812 s | 3.6, 2.7% | nine deploys, and the drill that stopped everything for 8 minutes |
| 12-24 | 35, 35 | 0.14, 0.15% | 90, 100 s | 5.3, 5.8% | two deploys |
| 12-25 | 35, 35 | 0.29, 0.29% | 212, 212 s | 0.5, 0.7% | deploys, and the provider moved the server |
| 12-26 | 35, 36 | 0.13, 0.13% | 100, 101 s | 0.6, 0.5% | the server restarted for an update |
| 12-27 | 36, 37 | 0.11, 0.10% | 0, 0 s | 2.3, 1.9% | nothing |
| 12-28 | 38, 39 | 0.05, 0.04% | 21, 20 s | 0.4, 0.2% | deploys; soccer's totals and spreads came in the evening |
| 12-29 | 53, 53 | 0.54, 0.58% | 104, 107 s | 6.7, 6.3% | a deploy, a restart by the provider, and more than eight hours with too little CPU time |

(From `measure`, whole days. The view starts on December 23 at 02:48 UTC, when the counting did.)

December 26 has the 100 seconds now that the old count left out. The 53 hours of the README come to 0.11%
([52766956116](../../measurements/runs/52766956116.md)). December 29 is what too little CPU time does: 659
connections had fallen so far behind that capture opened them again.

## Alternatives
- **Fixing the count in the normalizer:** it doesn't run while the server is down, which is what was missing.
- **Alerts for late updates and cut connections:** there's nothing I can do about either. They're the network's, or
  come with a rented server. They're counted, and an analysis can leave those hours out.

## Consequences
- The number is 5 to 20 times higher than the one the README had, and it's the right one.
- A connection that's behind isn't out of date by this count until it's cut. `late` is for that.
- What never had a connection isn't in it: a market that capture missed
  ([ADR 0001](0001-source-universe-and-sharding.md)).
