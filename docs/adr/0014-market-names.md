# 0014. Market names go through the raw topic

- **Status:** accepted
- **Date:** 2026-12-19

## Context
The stored tables identify markets and outcomes by Polymarket's ids: a condition id per
market, a token id per outcome. A dashboard that shows `0x5f6c…` tells a person nothing.
Capture already lists every market from the Gamma API every 5 minutes, and the listing has
each market's question, event, outcome names and end date.

## Decision
Capture writes what it lists into the raw topic, as `markets` control records of up to
200 markets each, on a session of its own (`listing`). It writes a market again only
when its listing changed. The normalizer turns each market into one row per outcome on
`pm.outcomes.v1`, and the sink loads them into `pm.outcomes`: one row per token, the
newest listing kept (ReplacingMergeTree on the listing time).

Two alternatives were turned down:
- A job writing names straight into ClickHouse: a second way into the store, which
  replays and `verify_store` wouldn't cover.
- The normalizer asking the Gamma API: a replay would then depend on what the API says
  that day, not on what capture recorded.

Grafana reads the names and the tick tables through its ClickHouse plugin, as a user
that can only `SELECT` from `pm`, with at most 1 GB and 60 s per query.

## Consequences
Names replay like trades and books, and `verify_store` checks `pm.outcomes` with the other
tables. A name is at most one listing (5 minutes) behind Polymarket's. After a restart,
capture writes every market once more; the table keeps one row per token.
