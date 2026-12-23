# 0007. The raw topic: one partition, records numbered per session

- **Status:** accepted; a message holds a round of these records since
  [0025](0025-rounds-as-messages.md)
- **Date:** 2026-12-19

## Context
Zero loss has to be provable, and a replay has to apply each token's updates in order.

## Decision
- Every record carries its connection, a session id (new on every connect) and
  a number within the session. Capture's own events (connected, subscribed, closed with
  the reason) are numbered in the same sequence.
- `pm.raw.v1` has **one partition**, so its order is capture's receive order across all
  connections. Every reader refuses more partitions.

## Why
- Numbering makes loss countable: 3,579,697 records numbered by capture, the same
  3,579,697 on the broker, none missing or repeated ([50389547992](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/50389547992)).
- With 8 partitions, the first chaos run failed. A capture restart moves tokens to other
  connections, and readers taking partitions in chunks applied newer updates first: 444
  gaps the live run never saw ([50413661329](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/50413661329)). A merge across partitions
  fixed that, but tied every partition to the slowest one. Redpanda runs on one core, so
  8 partitions bought nothing.

## Consequences
One normalizer reads the whole stream. Scaling out means lanes: a partition per group of
markets, chosen by capture, so a market never changes partition. Built in ADR 0017, as a
raw topic per lane, each with one partition.
