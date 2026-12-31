# 0034. The one query has the price of Polymarket's own history

- **Status:** accepted; adds to [ADR 0020](0020-kept-for-analysis.md)
- **Date:** 2026-12-28

## Context
My first project's forecasts are points of Polymarket's price history. The one query of this
project (`pm.resolved_markets`) had two prices next to each other. `mid` is empty when a side of the book
is. `shown` is what Polymarket's site shows, and falls back on the last trade.

Neither is the price that missed. The history's price is the middle of the best bid and the best ask, with
an empty side counted as 0 or $1. That isn't in Polymarket's documentation. Of 339 open soccer markets
with someone on at least one side, the history's newest price was exactly that for 334, and half a cent
off for 3 ([52346828825](../../measurements/runs/52346828825.md)).

It matters most where the question is. With nobody bidding and a best ask of 97 cents, that price is 48.5%,
`mid` is empty, and there's often no trade to show. Five to seven days before kickoff, 70% of the totals and
spreads that were priced 40-50% had a book like that ([52345332288](../../measurements/runs/52345332288.md)).
Without a price they'd have dropped out of the analysis, and they're what it's about.

## Decision
- **`history_price`** is that price, and **`full_spread`** how far apart the two sides are, measured the
  same way. Both are alias columns of `pm.liquidity_1h`: computed when they're read, from the bid and ask
  that have been stored all along. So they take no space, and they're there from the first day.
- **With both sides empty,** the history keeps its last price. So does the one query, from the token's
  hours before. That's rare: 10 of the 19,623 books in that run, and none of the four kinds'
  (52345332288 above).
- **With no book from that hour,** both are empty. Counting two missing sides as 0 and $1 would make every
  missing book a price of 50%.
- **The query also has** the outcome's index, what the market asks, its match (the slug up to the date,
  the same for all of a match's markets), how long it had been listed, and what it traded in all.

## Checked
- An integration test has a book that nobody bids on, one that nobody sells into, one with both sides empty and an
  hour without a book.
- **The server's own prices against the history.** Of 1,243 books from December 30 at 12:00 UTC, up to 250 of each
  kind, 97.7% were within a cent of the history ([52987720932](../../measurements/runs/52987720932.md)). The day before,
  it was 97.4% of 1,248 ([52862997594](../../measurements/runs/52862997594.md)).
- **Why the rest differ** (*corrected on 2026-12-31*). I had written that the history only gets a price when a book
  changes. It doesn't: it looks at every book once a minute, and the point of 12 hours is the first of those looks, for
  600 of 600 books ([52990896907](../../measurements/runs/52990896907.md)). The store has the book on the hour, and
  Polymarket looks some 20 seconds later. To see that, a run kept 1,000 soccer books for half an hour and compared them
  with the history minute by minute. 20 seconds into the minute, 95% of 20,938 looks had exactly the store's price and
  98% were within a cent. For every other one, the book had that price at most 40 seconds before or after
  ([52994041675](../../measurements/runs/52994041675.md)). So `data` now looks for a price that differs in the book's
  changes around that moment, and says how many it finds there.

## Alternatives
- **Computing it in the analysis:** then the check against Polymarket's history would test another
  expression than the one the answer uses.
- **Storing it:** two more numbers a row, for what the bid and ask already say.

## Consequences
- The Server workflow's `data` compares the store with Polymarket's history again on every run
  (`pmrt.prices`), for the newest 00:00 or 12:00 UTC that the history has. That's one to two days back: the
  price of 12 hours only gets there long after they're over.
- `shown` stays. It's what someone looking at the site would have seen.
