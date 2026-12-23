# 0003. Store derived data; keep raw messages only in a 6-hour buffer

- **Status:** accepted; its retention replaced by [ADR 0020](0020-kept-for-analysis.md)
- **Date:** 2026-12-17

## Context
A 30-minute run measured ~11,000 messages a second, about 568 GB of JSON a day
([50386014868](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/50386014868)). The VM has 200 GB.

## Decision
Raw frames go to a rolling buffer (`pm.raw.v1`, 6 hours or 40 GiB) used for replay. The
normalizer keeps every book in memory and stores what analysis needs: every trade, every
top-of-book change, depth per token per minute, every book at each quarter hour, gaps,
and market events.

## Why
The derived tables cost ~3.9 GB a day on merged parts: top of book 6.2 bytes a row
(~2.2 GB a day), depth ~0.9, books ~0.8, trades ~0.05 ([50423646617](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/50423646617)).
Retention of top of book 21 days, depth 60 and books 14 uses ~110 GB.

## Consequences
- A bug in the normalizer costs a replay inside the 6-hour window, not data; beyond it,
  data derived wrongly stays wrong.
- Questions that need every message (queue position, exact book at any millisecond) are
  out of reach after 6 hours.
