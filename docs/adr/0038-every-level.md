# 0038. Whole books are compared on every level

- **Status:** accepted
- **Date:** 2026-12-29

## Context
The question is about depth, but until now only the best prices were checked: Polymarket sends its own with
every change, and the rebuilt ones equal them on 5,819,852 of 5,819,852 messages
([run 50394243182](../../measurements/runs/50394243182.md)). A level further down could be wrong for hours, and
every depth in the store with it.

Polymarket also sends whole books: when a connection subscribes, and after trades. Each one has the number
of the last change in it. In that run 5,734 of them had the number that the rebuilt book was at already, so
both should be the same book. The normalizer loaded the new one over its own without a look.

## Decision
- **Compare first, then load.** When the epoch and the number are the same, both sides must have the same prices
  with the same sizes, on every level.
- **Count what comes out:** the same, sizes that differ, levels that are missing, levels too many, or other levels.
  It's in the normalizer's summary (so in every smoke test), a metric
  (`pmrt_normalizer_snapshots_compared_total`), and in `measure`, next to the check of the best prices.
- **No alert of its own.** `BooksDisagree` watches the best prices, which every change is checked against. This
  number is for reports: it says how far the depth can be trusted.

## Checked
- **In half an hour of live data** with two lanes, while the chaos test broke everything in turn, 46,735 whole books
  came with the number that the rebuilt one was at. All of them were the same on every level. So were the best
  prices, on 14,814,228 of 14,814,228 messages ([52367075343](../../measurements/runs/52367075343.md)).
- **On the server** it's counted all the time, and `measure` shows it for any window. In the 24 hours from
  December 29 at 21:00 UTC all 1,244,278 whole books were the same on every level, and so were the best prices,
  1,238,501,312 times ([52862053740](../../measurements/runs/52862053740.md)).

## Quiet books too
*Added on 2026-12-31.* Polymarket sends a whole book after a trade. So the books that nobody trades were only compared
when their connection came back, and those thin ones are what the question is about. Worse, if a book's changes had just
stopped coming, nothing would have said so: it would only have looked quiet. 13 prices without a reason
([ADR 0034](0034-the-price-of-the-history.md)) made me ask whether that happens.

- **Not by itself,** as far as five hours can tell: 242,968 copies on new connections, and no change missed
  ([53026423240](../../measurements/runs/53026423240.md)). Nor after a cut: with 844 connections cut on purpose,
  203,924 copies came, and none had a change that the rebuilt book hadn't
  ([53068199137](../../measurements/runs/53068199137.md)).
- **On the server it's counted.** When a connection comes back, every book on it comes again, with the time of its
  last change. If that was more than 5 seconds before the gap and the rebuilt book hasn't got it, a change was missed.
  `measure` and `status` show how many (`pmrt_normalizer_books_until_gaps_total`).
- **The first count: none.** The deploy on January 1 at 14:06 UTC cut all 108 connections, most of them open for 19
  hours. 46,562 books came again once the new normalizers were running, and none had missed a change before that
  ([53149445321](../../measurements/runs/53149445321.md)). Of the 13 prices, 11 were old ones in the history, and for 2
  nothing says which side was old.
- **Tried on the live feed,** with the changes of 400 markets thrown away on purpose, three times. It found 1,164 of the
  1,256 books that had missed one. Of the others, 84 had changed again during the gap, and then it can't tell, and 8 never
  came again, because their market had closed. With nothing thrown away, it counted none of 12,988
  ([53051934810](../../measurements/runs/53051934810.md)). In the chaos test 128,745 books came again, and none had missed
  a change ([53054277596](../../measurements/runs/53054277596.md)).

## Consequences
- A book that nobody trades is only compared when its connection comes back.
- A book is compared at most once per whole book it sends, so a wrong level counts once, not on every change.
