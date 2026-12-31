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

## Consequences
- A book that Polymarket never sends again after subscribing isn't compared. Those are the ones nobody trades.
- A book is compared at most once per whole book it sends, so a wrong level counts once, not on every change.
