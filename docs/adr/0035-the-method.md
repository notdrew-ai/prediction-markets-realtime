# 0035. How the question is answered, written down before the first match is played

- **Status:** accepted
- **Date:** 2026-12-28

## Context
The question is whether thin order books explain why soccer's totals, spreads, team totals and
first-half totals, when priced 40-50% a week before kickoff, win so much less often than that. There
are many ways to ask it: how long before kickoff, which price, what counts as thin. Whoever picks them
after seeing who won can get the answer they like. So all of it is fixed here, and merged, before the
first match of the sample kicks off.

**What was known by then:**

- By kind of market, over a year, these four missed by 15 to 24 points and match winners by 4.7
  ([my first project](https://github.com/notdrew-ai/prediction-markets-pipeline#results)).
- That project's daily snapshots, which have a spread for 2,300 week-ahead forecasts of all kinds,
  missed more where it was wide: by 8.7 points over 50 cents, and by 1.5 or less up to 10. They leave
  out every book in which nobody bids.
- Five to seven days before kickoff, 96% of these markets' books that were priced 40-50% were wider than 10
  cents, and in 68% nobody was bidding ([52363717995](../../measurements/runs/52363717995.md)). Of the match
  winners' books in that range, 90% were as wide, but all of them had a bid.

## Decision
**The markets.** Totals, spreads, team totals and first-half totals of every soccer match that kicks
off from January 4 to January 31, 2027 (UTC). They're captured from listing since December 28
([ADR 0033](0033-soccer-totals-and-spreads.md)), so whichever of these was listed six days before
kickoff has its book from then. First outcomes only, because the other side is the mirror image. Resolved
with a winner, and $1,000 or more traded by the close, by Polymarket's own count (`volumeNum`), as in the
first project. The same without that limit is a second cut. Match winners are reported next to them.

A match is soccer's if it has a market on ending in a draw, and its league has none of cricket's own kinds
(`pm.soccer_markets`). The first project tells leagues apart in much the same way. *Corrected on 2026-12-29,*
before the first match of the sample: the code asked for these kinds by name only, and basketball, football
and hockey use the same names. That day 265 of the 8,704 markets that it would have taken weren't soccer's.
The rule takes exactly the 8,439 that have Polymarket's own soccer tag, and 743 match winners, 12 of them from
two English leagues and without the tag ([52622696872](../../measurements/runs/52622696872.md)). `data` makes
the same comparison on the server, and `analysis` names the leagues in the sample.

**The time.** 6 days before kickoff: the last full hour that's at least 144 hours before it. Not 7
days, because more than half of these markets are listed later than that
([52355390859](../../measurements/runs/52355390859.md)). Then the same calculation at 72 and 24 hours.

**The book.** The one stored on that hour, if its connection was live. A market that wasn't listed yet,
or whose connection was down, isn't in the sample.

**The price.** `history_price`, the price the first project's forecasts are made of
([ADR 0034](0034-the-price-of-the-history.md)), from 40 up to 50 cents.

**Thin.** `full_spread` over 10 cents, an empty side counted as 0 or $1. That's where Polymarket's own
site stops showing the middle as the price. Thick is everything else. Thin books in which nobody bids
at all get a line of their own. Most are like that. Match winners' books are nearly as wide and do have
bids, and match winners miss far less, so the empty side may matter more than the width.

**The miss.** The average price minus the share that won, in points.

**How sure.** 95% intervals from drawing as many matches as there are, with replacement, 10,000 times.
Matches and not markets: one has up to 36 of these, and when it ends 0-0, every "over" in it loses.

**The answer** is the miss in thin books minus the miss in thick ones:

| | |
| --- | --- |
| **Yes,** thin books explain it | The difference is 10 points or more, and its interval stays above 0 |
| **No** | The whole interval is under 10 points |
| **Not settled** | Anything else, and then the README says that |

10 points, because the four kinds missed by about 19 together: if thin books are the reason, most of that
has to come from them.

**A second look.** The markets that had a thin book at 40-50% six days out: by how much do the same
markets miss at 72 and at 24 hours, once people quote?

**When.** Once every match that kicks off by January 31 has been played, and not a day earlier, however
clear it looks. The first project had 20,386 of these markets in a year, 56 a day, so there should be
more than 1,000 by then. Around 200 of them should have a thick book: that's an estimate by another Claude
session, which reviewed this project. It makes the interval about 8 points either way, narrow enough to
tell 20 points from none.

[`pmrt.analysis`](../../src/pmrt/analysis.py) does all of this, and the Server workflow's `analysis`
runs it on the server. Until 2027-02-01 08:00 UTC, and while more than 1% of the markets have no result,
it prints only how many there are in each group, and does the calculation on shuffled results: every
market gets the result of another one, so the difference should be about nothing. It doesn't print the
two groups' own misses then, since shuffling keeps how many won in all.

Whatever else is tried on the results later is labeled "looked at afterwards".

## Alternatives
- **Looking as the data comes in,** and stopping when it's clear: with enough looks, chance alone
  makes something clear.
- **A regression on the spread:** uses more of the data, and nobody can check it by counting.
- **Other limits for thin,** such as the depth near the middle: there's one question, so there's one
  definition. 10 cents is Polymarket's own.

## Consequences
- One month, one winter, one sport. The answer is about these, and the README says so.
- If the books fill up later than six days before kickoff, thick ones stay rare, and "not settled" is a
  real possibility.
