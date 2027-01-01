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
- **The server's own prices against the history,** up to 250 books of each kind. On December 30 at 12:00 UTC 97.7% of
  1,243 were within a cent of it, twelve hours later 99.4% of 1,242, and on December 31 at 12:00 97.8% of 1,249
  ([53150593708](../../measurements/runs/53150593708.md)).
- **Most of the others are a few seconds apart** (*corrected on 2026-12-31*). I had written that the history only gets
  a price when a book changes. It doesn't: it looks at every book once a minute, and the point of 12 hours is the
  first of those looks, for 600 of 600 books ([52990896907](../../measurements/runs/52990896907.md)). The store has
  the book on the hour, and Polymarket looks some 20 seconds later. To see that, a run kept 1,000 soccer books for
  half an hour and compared them with the history minute by minute. 20 seconds into the minute, 95% of 20,938 looks
  had exactly the store's price and 98% were within a cent. For every other one, the book had that price at most 40
  seconds before or after ([52994041675](../../measurements/runs/52994041675.md)). That's the reason for 50 of the 64
  prices that weren't within a cent.
- **For 12 of the last 14, the history was off** (*added on 2027-01-01*). 11 of them are from December 30, and it had
  dropped out half an hour before: at 11:21 UTC it had no look at 1,066 of 1,230 books like these
  ([53073271207](../../measurements/runs/53073271207.md)). Ten of its prices for 12:00 came right after that, at
  11:22, and hadn't changed since. The eleventh was a price that the book had left at 11:19. In the store, nine of
  those ten books changed again within seven minutes. Each change brings Polymarket's own best prices, and they were
  the same as the store's ([ADR 0038](0038-every-level.md)). The twelfth is from December 31 at 12:00, after a smaller
  dropout: no look at 172 of 1,240 books at 11:38.
- **For the other two,** neither the book nor the history had moved for half a day, so nothing says which one was old.
- **Without a dropout the history is nearly always right.** On January 1 there was none before noon, and of 860,763
  looks around that time 3 had a price that the book hadn't had within a minute of it
  ([53076670071](../../measurements/runs/53076670071.md)). Around the midnight before, it was 52 of 428,330, and 50 of
  those were two books whose price stood still for 24 and 26 minutes
  ([53034181498](../../measurements/runs/53034181498.md)).
- **And the store's books hadn't gone wrong.** When the deploy on January 1 brought them again, none of the 46,562
  that were checked had missed a change ([ADR 0038](0038-every-level.md)).

`data` finds these reasons itself: a moment away, one odd look, or an old price in the history. What's none of these
it lists, with the times of the last changes on both sides, because then the store's book may be the old one. It goes
by Polymarket's looks in the minutes before and after, and by its first look, which can be late (a minute for 36 of
1,238 books and hours for 4 more, [53024216155](../../measurements/runs/53024216155.md)). On Polymarket's real
answers, with a made-up store for each of 82 books, it told an old history from an old store every time
([53042392780](../../measurements/runs/53042392780.md)).

## Alternatives
- **Computing it in the analysis:** then the check against Polymarket's history would test another
  expression than the one the answer uses.
- **Storing it:** two more numbers a row, for what the bid and ask already say.

## Consequences
- The Server workflow's `data` compares the store with Polymarket's history again on every run
  (`pmrt.prices`), for the last three times, 00:00 or 12:00 UTC, that the history has. The newest is one to two
  days back: the price of 12 hours only gets there long after they're over.
- `shown` stays. It's what someone looking at the site would have seen.
