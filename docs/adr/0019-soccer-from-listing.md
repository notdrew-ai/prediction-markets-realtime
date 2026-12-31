# 0019. Soccer's match winners from the day they're listed

- **Status:** superseded by [ADR 0033](0033-soccer-totals-and-spreads.md)
- **Date:** 2026-12-22

## Context
The analysis this platform is for asks whether thin books explain why soccer markets that were
priced 40-50% a week before kickoff won far less often than that. It compares each "Will X win on
DATE?" market's book from about a week out with the result.

*Corrected on 2026-12-30:* this said that these markets were priced around 47% and won only 18-35% of
the time. That was the group priced 40-50%, not soccer's markets in general, and I had sorted it by
league. Sorted by what's being asked, match winners missed by only 4.7 points over a full year, and
totals, spreads and team totals by 15 to 24. So the totals that this decision left out are what the
analysis needs ([ADR 0033](0033-soccer-totals-and-spreads.md)).

ADR 0001 captures markets once they've traded $1,000. Soccer trades late: of the 42 of these
markets 7 to 14 days from kickoff, 1 had traded that much, and of the 316 that were 3 to 7
days out, 14 ([51189727244](../../measurements/runs/51189727244.md)). The rest would have joined days
later, after the books in question were gone.

## Decision
Capture also lists every open soccer match-winner market ("Will X win on DATE?" and the
draw), with no volume cutoff: Gamma's `sports_market_types=moneyline` under its soccer tag.

## Why
- It's small: 695 markets on 7 more listing pages, 4 seconds (same run), next to the 15,844
  above the cutoff ([51184753767](../../measurements/runs/51184753767.md)). They're quiet, so they add tokens, not load.
- Dropping the cutoff for all of soccer would add 27,833 markets (exact scores, corners,
  totals), most of the feed's cost for nothing the analysis asks.

## Consequences
- Half of these markets are listed less than 6.8 days before kickoff, a quarter less than
  2.9 and three quarters less than 7.0 (same run). So for about three in four there's no book from
  7 days out, whatever is captured, and the analysis has to allow a shorter horizon too.
  (*Corrected on 2026-12-30:* this said for half.)
- A market's scheduled end (`outcomes.end_ts`) is its kickoff time: the two were equal for all
  219 soccer markets compared ([51186196746](../../measurements/runs/51186196746.md)).
- Other analyses need their own listing here, before their markets open.
