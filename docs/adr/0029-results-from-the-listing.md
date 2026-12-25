# 0029. What a market paid is asked for once it has closed

- **Status:** accepted; completes the one query of [ADR 0020](0020-kept-for-analysis.md)
- **Date:** 2026-12-24, corrected 2026-12-25 (markets added to an open connection)

## Context
`pm.resolved_markets` has every market whose result the platform knows. It knew one from a single
place: the `market_resolved` event on the market channel. Polymarket sends that once, to the
connections that follow the market, and each market is on one
([ADR 0001](0001-source-universe-and-sharding.md)).

For a market that was there when its connection opened, the event is reliable. In an hour of
watching, 40 of those closed, and each one's event came within 0.6 seconds
([51632401086](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51632401086), [saved](../../measurements/2026-12-24-results.json)).
Two things lose it:

- **The connection is down for that moment,** or the platform is being updated. While the chaos test
  broke things, 13 markets closed, and the events of 4 of them reached no one
  ([51635334177](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51635334177)).
- **The market was added to a connection that was already open.** These events have to be asked for
  (`custom_feature_enabled`). Until 2026-12-25 capture asked when it opened a connection, but not
  when it added a market to one. The first version of this record missed that, because the hour
  above watched a fixed list. The server showed it: from 00:00 to 02:14 UTC on 2026-12-25, 98 of
  181 markets closed without an event, and no connection had been down
  ([51707641155](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51707641155)).
  Side by side for 70 minutes, again with none down, capture as it was heard of 8 of the 24 markets
  that it had added and that closed. Asking for each one it adds, it heard of 26 of 28
  ([51708156155](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51708156155)).

The event also names a winner, and not every market has one. When a match is called off, a share of
each side pays what it last traded at: that was 9 of the last 4,000 soccer match winners to close
([51632734926](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51632734926)).
Counted as lost, they'd bend the very win rate the analysis is about.

## Decision
- **Every message that adds markets asks for the event,** not only the one that opens a connection.
- **When a market leaves the listing, capture asks the Gamma API for it by id,** after every listing
  until it's resolved. It writes what a share of each outcome paid to the raw topic, as `results`
  control records next to the names ([ADR 0014](0014-market-names.md)). A request takes 100 markets,
  so it's usually one per lane every five minutes.
- **The markets it waits for are on disk,** so the ones that close during an outage are asked for
  after it, even days later. A result stays on that list until the listing after, in case capture
  stops before the broker has it.
- **It takes the first answer.** Of 170 markets, all had their final prices the moment the listing
  showed them closed ([51633207167](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51633207167)).
- **A deploy adds the markets the store has no result for** to capture's list
  ([`missing-results.sh`](../../infra/vm/missing-results.sh)). Capture leaves out those still listed.
  So what closed before there was a list gets its result too, and what closes between a backup and
  its restore on a new server.
- **It's a row of its own,** `market_closed` in `pm.lifecycle`, beside the event's `market_resolved`.
  It comes from the raw topic, so a replay rebuilds it and the store check covers it.
- **The one query goes by what was paid,** and by the event until that's there. `payout` is what a share
  of the outcome paid. `won` is empty when that's neither a dollar nor nothing.
- **An alert, ResultsOverdue,** warns when over 100 markets have waited for two hours.

The live test starts with three markets decided long ago on capture's list: one that paid Yes, one
that paid No and one that was called off. All three have to end up in the store as they were decided.

## Alternatives
- **Only asking, and dropping the event:** one source less, but nothing to compare it with, and the
  listing is up to five minutes later.
- **A job that asks about every market ClickHouse has no result for:** a second way into the store,
  which the replay wouldn't cover. ADR 0014 turned that down for the names. The deploy only says
  which ones are missing, and capture asks.
- **The results of [the daily pipeline](https://github.com/notdrew-ai/prediction-markets-pipeline):** it
  has them too, but then the analysis needs two databases to agree on every market.

## Consequences
- What closed on the server before 2026-12-24 19:00 UTC has a result only if it was announced. The
  others get theirs with the first deploy after the one that brings this. None of those markets
  had a book from a week before its end anyway: the server had run for two days.
- With the event, tokens added later also send their best prices as messages of their own, which only
  a diagnostic reads: about 6% more messages for those tokens.
- A market that left the listing and never closes is asked for during 30 days.
- The Server workflow's `data` shows, for each of the last days, how many results came from both, how
  many from one only, and how many paid no winner.
