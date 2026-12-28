# 0005. ClickHouse as the tick store, with each row's identity as its sorting key

- **Status:** accepted
- **Date:** 2026-12-18

## Context
Derived rows arrive at thousands a second, are read by time ranges and tokens, and can be
delivered more than once (ADR 0006).

## Decision
ClickHouse 26.8 with a low-memory configuration. One ReplacingMergeTree table per topic,
whose sorting key is the row's identity: token, `epoch`, `seq` and time for top of book;
token and minute for depth; token and boundary for books. A repeated row is merged away
and `FINAL` reads each once.

## Why
- The first schema stored a random 128-bit id in hex: 49.5 bytes a row for top of book,
  ~15 GB a day ([50406416166](../../measurements/runs/50406416166.md)). Without it, with codecs, 6.2 bytes a row ([50423646617](../../measurements/runs/50423646617.md)).
- DuckDB or MotherDuck allows one writer at a time; TimescaleDB compresses and scans this
  shape worse; Iceberg suits a later archive tier.

## Consequences
- Counts before a merge can include duplicates; checks read with `FINAL`.
- The sink inserts with named columns, so an unknown field is rejected, not dropped.
