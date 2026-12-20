# 0008. Processing in Python

- **Status:** accepted
- **Date:** 2026-12-19

## Context
The normalizer parses every frame, updates books and derives rows, at 11,000 messages a
second on average and ~18,000 at peaks, on one core.

## Decision
Python 3.12 with orjson, a hot path written flat, cached price parsing, and diagnostics
off in the service (on in the check tool). Capture doesn't parse at all.

## Why
- Profiling a replay of live data took the normalizer from 52–68 µs a record to 28 µs. At
  15,600 records a second it kept up: event to stored p50 0.70 s, p99 1.37 s
  ([50430117746](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/50430117746)).
- Compiling the hot path with mypyc measured only 1.33×.
- Flink or Spark would be a JVM cluster on a 2-core box.

## Consequences
At ~18,000 a second on the slowest runners it fell 20–30 s behind. If the VM can't keep
up, the options are a smaller universe or lanes (ADR 0007); Rust only if those aren't
enough.
