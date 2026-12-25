# 0029. What a market paid is asked for once it has closed

- **Status:** accepted; completes the one query of [ADR 0020](0020-kept-for-analysis.md)
- **Date:** 2026-12-24, changed 2026-12-25 (the announcements aren't used any more)

## Context
`pm.resolved_markets` needs to know what every market paid. At first it took that from a single
place: the `market_resolved` event on the market channel. Polymarket sends it once, to the
connections that follow the market, and each market is on one
([ADR 0001](0001-source-universe-and-sharding.md)). Three things are wrong with that:

- **It can be missed.** While the chaos test broke things, 13 markets closed, and the events of 4 of
  them reached no one ([51635334177](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51635334177)).
- **It has to be asked for, every time.** One message that adds markets without asking
  (`custom_feature_enabled`) also turns the events off for others on the same connection. Capture
  asked when it opened a connection, but not when it added markets to one. So on the server, from
  00:00 to 02:14 UTC on 2026-12-25, 98 of 181 markets closed without an event, though no
  connection had been down ([51707641155](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51707641155)).
  Side by side for 75 minutes, on the same 112 markets that closed: asking every time, capture heard
  of all 112. The way it was, it heard of 66: 14 of the 36 it had added, and 52 of the 76 that had
  been there from the start
  ([51718464869](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51718464869), [saved](../../measurements/2026-12-24-results.json)).
- **It names a winner, and not every market has one.** When a match is called off, a share of
  each side pays what it last traded at: that was 9 of the last 4,000 soccer match winners to close
  ([51632734926](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51632734926)).
  Counted as lost, they'd bend the very win rate the analysis is about.

And asking every time has a price. The same flag brings `best_bid_ask`, a message for every change of a
best price, which the price changes say already. That's one message in five
([51718604142](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51718604142)),
on a server that's short of CPU time ([ADR 0016](0016-paid-vps.md)). It also sends every new market
on Polymarket to every connection. Without it, everything else still comes, the same number of each
([51728961670](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51728961670)).

## Decision
- **When a market leaves the listing, capture asks the Gamma API for it by id,** after every listing
  until it's resolved. It writes what a share of each outcome paid to the raw topic, as `results`
  control records next to the names ([ADR 0014](0014-market-names.md)). A request takes 100 markets,
  so it's usually one per lane every five minutes.
- **It doesn't ask for the events at all.** So there's one way to a result, which can't be missed, and
  a fifth fewer messages.
- **The markets it waits for are on disk,** so the ones that close during an outage are asked for
  after it, even days later. A result stays on that list until the listing after, in case capture
  stops before the broker has it.
- **It takes the first answer.** Of 170 markets, all had their final prices the moment the listing
  showed them closed ([51633207167](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51633207167)).
- **A deploy adds the markets the store has no result for** to capture's list
  ([`missing-results.sh`](../../infra/vm/missing-results.sh)). Capture leaves out those still listed.
  So what closed before there was a list gets its result too, and what closes between a backup and
  its restore on a new server.
- **It's a row,** `market_closed` in `pm.lifecycle`. It comes from the raw topic, so a replay rebuilds
  it and the store check covers it. In the one query, `payout` is what a share of the outcome paid.
  `won` is empty when that's neither a dollar nor nothing.
- **An alert, ResultsOverdue,** warns when over 100 markets have waited for two hours.

The live test starts with three markets decided long ago: one that paid Yes, one that paid No and one
that was called off. All three have to end up in the store as they were decided. The chaos test reads
the one query for the markets that closed while it ran.

## Alternatives
- **Asking for the events too,** in every message. It was built that way first, and it worked: they come
  within a second, and they never disagreed with the listing about a winner (301 markets,
  [51707641155](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51707641155)).
  But the analysis waits a month for its data and doesn't need its results in a second, and the
  messages that come with them cost CPU time all day.
- **A job that asks about every market ClickHouse has no result for:** a second way into the store,
  which the replay wouldn't cover. ADR 0014 turned that down for the names. The deploy only says
  which ones are missing, and capture asks.
- **The results of [the daily pipeline](https://github.com/notdrew-ai/prediction-markets-pipeline):** it
  has them too, but then the analysis needs two databases to agree on every market.

## Consequences
- A result comes some minutes after the market closed: the listing is read every five, and Polymarket's
  API can be as late again.
- `pm.lifecycle` gets no new `new_market` and `market_resolved` rows. Nothing read the first kind, since
  the names come from the listing. The one query still falls back on the second for the days that
  have them.
- `pmrt.normalize.check` could also compare the books with `best_bid_ask`, and has none to compare with
  now. The other check goes on, against the best prices on every price change.
- Message counts from before this include those messages. In the feed's first measurement they were 19%
  of the 11,040 a second
  ([50386014868](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/50386014868)).
- What closed on the server before 2026-12-24 19:00 UTC has a result only if it was announced. The
  others get theirs with the first deploy after the one that brings this. None of those markets
  had a book from a week before its end anyway: the server had run for two days.
- A market that left the listing and never closes is asked for during 30 days.
- The Server workflow's `data` shows, for each of the last days, how many markets closed, where their
  results came from and how many paid no winner.
