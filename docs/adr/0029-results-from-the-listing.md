# 0029. What a market paid is asked for once it has closed

- **Status:** accepted; completes the one query of [ADR 0020](0020-kept-for-analysis.md)
- **Date:** 2026-12-24

## Context
`pm.resolved_markets` has every market whose result the platform knows. It knew one from a single
place: the `market_resolved` event on the market channel. Polymarket sends that once, to the
connections that follow the market, and each market is on one ([ADR 0001](0001-source-universe-and-sharding.md)).
So a result was lost when that connection was down for those seconds, when the platform was being
updated, or when the listing dropped the market first and capture had already unsubscribed it.

WATCH

The event also names a winner, and not every market has one. When a match is called off, a share of
each side pays what it last traded at: that was 9 of the last 4,000 soccer match winners to close
([51632734926](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51632734926)).
Counted as lost, they'd bend the very win rate the analysis is about.

## Decision
- **When a market leaves the listing, capture asks the Gamma API for it by id,** after every listing
  until it's resolved. It writes what a share of each outcome paid to the raw topic, as `results`
  control records next to the names ([ADR 0014](0014-market-names.md)). A request takes 100 markets,
  so it's usually one every five minutes.
- **The markets it waits for are on disk,** so the ones that close during an outage are asked for
  after it, even days later. A result stays on that list until the listing after, in case capture
  stops before the broker has it.
- **It's a row of its own,** `market_closed` in `pm.lifecycle`, beside the event's `market_resolved`.
  It comes from the raw topic, so a replay rebuilds it and the store check covers it.
- **The one query goes by what was paid,** and by the event until that's there. `payout` is what a share
  of the outcome paid. `won` is empty when that's neither a dollar nor nothing.
- **An alert, ResultsOverdue,** warns when over 100 markets have waited for two hours.

The live test starts with three markets decided long ago on capture's list: one that paid Yes, one
that paid No and one that was called off. All three have to end up in the store as they were decided.

## Alternatives
- **Only asking, and dropping the event:** one source less, but nothing to compare it with, and the
  event is there minutes earlier.
- **A job that asks about every market ClickHouse has no result for:** a second way into the store,
  which the replay wouldn't cover. ADR 0014 turned that down for the names.
- **The results of [the daily pipeline](https://github.com/notdrew-ai/prediction-markets-pipeline):** it
  has them too, but then the analysis needs two databases to agree on every market.

## Consequences
- What closed before this was deployed has the event only. None of those markets had a book from a week
  before its end anyway: the server had run for two days.
- A market that left the listing and never closes is asked for during 30 days.
- The Server workflow's `data` shows, for each of the last days, how many results came from both, how
  many from one only, and how many paid no winner.
