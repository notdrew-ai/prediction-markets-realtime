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
- A second round took another 19% off the whole service, on the same machine: 31.6 to 25.6 µs
  a record at 4,500 a second, 29.7 to 24.1 at 9,000
  ([51205257590](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51205257590),
  [summary](../../measurements/2026-12-23-normalizer-cpu.json)). On the server, where a record
  cost 126 µs at 5,079 a second
  ([51221223921](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51221223921),
  [its profile](../../measurements/2026-12-23-host-profile-normalizer.txt)), no single step stood
  out. Much of it was waiting for memory: tens of thousands of books don't fit in a CPU's cache.
  So a token's book and its bookkeeping are one object now, looked up once per change; the
  usual case of each step is written in place; and `best_bid_ask` frames, one in six, which
  only a diagnostic reads, are counted without being parsed (since
  [ADR 0029](0029-results-from-the-listing.md) they don't come at all). On the server, at the same 9,800
  frames a second, that took the two normalizers from 0.69 and 0.67 cores to 0.60 and 0.58, and
  their p99 delay from 4.8 and 4.5 s to 3.3 and 3.4
  ([before](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51250516803),
  [after](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51250535681)).
- The rows due when a minute, a quarter hour or an hour ends used to be written in one go,
  while the stream waited: with one server lane's 15,800 tokens that was 0.12, 0.24 and 0.36 s
  on a GitHub runner, and several times that on the server's slower cores. They're spread over
  20 seconds of the stream now ([ADR 0028](0028-after-the-slow-half-minute.md) says which), and the
  longest pause is 4 ms
  ([51215770051](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51215770051)).
  A token whose book changes before its turn gets its rows first, so they say the same.
- Compiling the hot path with mypyc measured only 1.33×.
- Flink or Spark would be a JVM cluster on a 2-core box.

## Consequences
At ~18,000 a second on the slowest runners it fell 20–30 s behind. If the VM can't keep
up, the options are a smaller universe or lanes (ADR 0007); Rust only if those aren't
enough.
