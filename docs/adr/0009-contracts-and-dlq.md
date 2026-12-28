# 0009. A contract per topic; bad messages to a dead-letter topic

- **Status:** accepted
- **Date:** 2026-12-18

## Context
Polymarket's messages are undocumented in places and can change without notice.

## Decision
- A JSON Schema per derived topic in `contracts/`, checked in CI against what the
  normalizer emits.
- Frames the normalizer can't read, and rows ClickHouse rejects, go to `pm.dlq.v1` with
  where they came from (raw offset, or table and error), never dropped.
- The sink isolates bad rows by halving a rejected batch until they're found, and retries
  anything else with backoff.

## Consequences
Dead letters raise an alert (ADR 0012). The schemas aren't in Redpanda's schema registry: the only
writer and the only reader of these topics are in this repository, where CI checks them before
anything runs. A registry pays off once someone else reads the topics.
