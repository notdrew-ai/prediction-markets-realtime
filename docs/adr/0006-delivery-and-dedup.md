# 0006. At-least-once delivery, idempotent storage

- **Status:** accepted
- **Date:** 2026-12-18

## Context
Any process can die between doing work and recording that it did it.

## Decision
- Every hop is at-least-once: the normalizer commits raw offsets only after every row
  derived from them is delivered, and the sink commits only after its insert.
- Storage is idempotent: a redelivered or replayed row has the same identity and is
  stored once (ADR 0005).
- Trades have no fill id in the feed (3,004 of 3,004 without a transaction hash), and 6%
  are byte-identical to one under a second earlier on the same connection
  ([50410980201](../../measurements/runs/50410980201.md)): separate fills of the same size. So a trade's identity is where it was received (raw session, number,
  place in the frame), not its content.

## Alternatives
Exactly-once transactions cover broker-to-broker hops only, not the insert into ClickHouse.

## Evidence
The chaos test kills the normalizer, the sink and capture with `kill -9`, takes ClickHouse
down, cuts the network and restarts the broker in one run. ClickHouse then holds exactly
the rows a replay of the raw topic implies, in all six tables: 15,838,957 raw records,
5,077,136 top-of-book rows ([50427894064](../../measurements/runs/50427894064.md)).
