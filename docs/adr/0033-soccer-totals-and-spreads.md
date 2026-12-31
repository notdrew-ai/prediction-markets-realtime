# 0033. Soccer's totals and spreads are captured from listing too

- **Status:** accepted; replaces [ADR 0019](0019-soccer-from-listing.md)
- **Date:** 2026-12-28

## Context
The question came from [my first project](https://github.com/notdrew-ai/prediction-markets-pipeline#results):
a week before kickoff, soccer markets priced 40-50% won far less often than that. I took them for
match winners ("Will X win on DATE?"), because that project had split them by league, and ADR 0019 had
capture list every one of those from the start, whatever it had traded.

Split by what a market asks, it's the others. Over a full year, match winners in that group missed by 4.7
points. Totals (over/under), spreads, first-half totals and team totals missed by 15 to 24.

And of those, the store had almost nothing. Capture takes a market once it has traded $1,000
([ADR 0001](0001-source-universe-and-sharding.md)), and these trade late. On 2026-12-28 Polymarket
listed 7,650 of them, for the 215 matches of the 8 days ahead, and 71 had traded that much
([52355390859](../../measurements/runs/52355390859.md)). The books of a match that wasn't captured are
gone for good.

## Decision
- **Capture lists these four kinds as well, whatever they've traded** (`src/pmrt/soccer.py`). Match
  winners stay as they were, to compare with.
- **From 8 days before kickoff to 6 hours after it.** Their listed end is the kickoff: for all 7,650 in
  that run.
- **`pm.outcomes` gets what a market asks** (`kind`) and when Polymarket listed it (`start_ts`). The
  row of a closed market in `pm.lifecycle` gets what it had traded in all (`volume_usd`). A deploy has
  capture look that up for the ones that closed before
  ([ADR 0029](0029-results-from-the-listing.md)).

## Why this window
- **Ahead:** the books wanted are from 7, 6 and 3 days and 24 hours before kickoff
  ([ADR 0020](0020-kept-for-analysis.md)).
- **Behind:** they close 2.6 hours after kickoff in the usual case, and 95 of 100 within 3.6. One that
  left the listing at kickoff would be asked for its result until then, and count as overdue. With no
  start at all, there'd also be at least 244 markets of matches since May that never closed.
- **A match that's put off** leaves the window with its 36 markets. They're still open, so they don't count as
  overdue, and if the new date comes near they're listed again.

## What it costs
December's last week has few matches. In the middle of the month the same window held 17,000 to 19,000 of these
markets, by the count of another Claude session, which reviewed this project. So I tried it with that many before
the server got it, by adding soccer's other kinds. Two lanes and the monitoring on GitHub's runners, 87
minutes each, from ten minutes after the markets were added
([52352085768](../../measurements/runs/52352085768.md)):

| | Markets | Messages a second | Until all of a message's rows are in the broker, p99 per lane | Memory, all containers |
| --- | ---: | ---: | --- | ---: |
| As before | 17,015 | 6,088 | 2.4, 2.4 s | 2.9 GB |
| With these four kinds | 24,602 | 6,315 | 2.4, 2.4 s | 3.0 GB |
| With 19,558 more markets | 36,573 | 7,319 | 2.3, 2.3 s | 3.3 GB |

- They're quiet markets: the four kinds are 45% more of them, and 4% more messages.
- Nothing waited in capture's buffer or got dropped. Adding them all at once closed no connection, with 79 new ones.
- The four kinds take about half a GB a day on the disk, and twice that when there are twice as many matches.
- A listing takes 2.8 minutes, where it took 1.4. So capture counts the five minutes between two of them from the
  start of the first now, and a stop doesn't wait until one is done.

## On the server
*Added on 2026-12-30.* Live since 2026-12-28 at 20:20 UTC. A quarter of an hour later the store had a book of every one of the
7,326 markets of these kinds that Polymarket listed for the next 6 days, in 206 matches, and of all 696 match winners
([52380061264](../../measurements/runs/52380061264.md)).

In the first 24 hours ([52606489133](../../measurements/runs/52606489133.md)) no frame was dropped, and at least 7.7 GB
of memory stayed free. The goal, 99% of what comes in with all its rows in the broker within 5 s, held in one lane
and not in the other: 4.9 and 5.7 s. These markets aren't the reason. The services used as much CPU as on the weekend
before, and for the first eleven and a half hours, with all of these markets, the platform was at its fastest
([52607719385](../../measurements/runs/52607719385.md), half hour by half hour). Then the provider gave the server 2.5
to 3.2 of its 6 cores, on the day it restarted all of its machines ([ADR 0016](0016-paid-vps.md)). Looking less far
ahead wouldn't have helped, so it stays at 8 days.

The 24 hours from December 29 at 21:00 UTC met the goal in both lanes: 3.8 and 4.1 s, although the provider restarted
the server in the middle of them ([52862053740](../../measurements/runs/52862053740.md)). Nothing was dropped, and at
least 6.1 GB of memory stayed free.

## Alternatives
- **Exact scores too:** over the year they missed most, by 37 points. But a week before kickoff hardly any
  is priced 40-50% now: 26 of the 2,035 that were 5 to 7 days out
  ([52345332288](../../measurements/runs/52345332288.md)).
- **All of soccer:** 19,623 markets for the 8 days ahead
  ([52346828825](../../measurements/runs/52346828825.md)), most of a kind the question isn't about.
- **A sample of the matches:** each one missed makes the thick books, which are the rare ones, rarer. If
  the server can't hold it all one day, the window shrinks to 6.5 days first.

## Consequences
- Of these markets, a quarter are listed less than 6.2 days before kickoff, and more than half less than 7
  (first run above). So 6 days is where the analysis starts
  ([ADR 0035](0035-the-method.md)).
- ADR 0019 said that half of the match winners have no book from 7 days out. It's three quarters: the run
  it cites has quartiles of 2.9, 6.8 and 7.0 days.
- The Server workflow's `data` compares the store with Polymarket's list: how many markets and matches
  of the next 6 days are on the list, and how many of them have a book.
- Matches played before this was live are missing from the analysis.
