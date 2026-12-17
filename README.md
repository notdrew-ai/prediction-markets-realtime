# Prediction Markets Realtime

A real-time market data platform over Polymarket's public order-book WebSocket:
capture → broker → stream processing → tick store → replay. It is the streaming
companion to the [Prediction Markets Pipeline](https://github.com/notdrew-ai/prediction-markets-pipeline),
which loads the same markets once a day.

**Status:** design. Step one is measuring the feed before building on it.

## Measure first

`src/pmrt/measure.py` is a read-only capture that sizes the feed:

1. Lists every open market with at least $1,000 of lifetime volume from Polymarket's
   Gamma API (the pipeline's universe) and collects their outcome tokens.
2. Deals the tokens out across several WebSocket connections (500 each by default),
   subscribes, and sends the documented `PING` every 10 seconds.
3. Runs single-connection probes with more tokens (2,000 and 5,000 by default) to see
   how many get an order-book snapshot, since Polymarket documents no per-connection limit.
4. Writes one JSON summary: events and bytes per second (p50/p95/p99/max), event mix,
   message sizes, latency against each event's own timestamp, the burst after a
   subscribe, reconnects and server closes, the busiest categories, and storage per day.

No raw messages are stored; the summary holds aggregates only.

```bash
uv sync
uv run python -m pmrt.measure --minutes 30 --out out/summary.json
```

In GitHub Actions: **Actions → measure → Run workflow** (inputs: minutes, shard size,
probe sizes).

## Data source and terms

Polymarket's market channel is public and needs no account. This project is analytics
only: no trading, and no raw data republished (only aggregates and small samples go in
Git). Polymarket's Terms of Use (effective 2026-08-11) were checked on 2026-12-17.
Kalshi data stays out without written permission.

## Development

```bash
uv sync                 # Python 3.12, pinned by uv.lock
uv run pytest           # unit tests and a local fake of the market channel
uv run ruff check . && uv run ruff format --check .
```
