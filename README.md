# Prediction Markets Realtime

A real-time market data platform over Polymarket's public order-book WebSocket:
capture → broker → stream processing → tick store → replay. It is the streaming
companion to the [Prediction Markets Pipeline](https://github.com/notdrew-ai/prediction-markets-pipeline),
which loads the same markets once a day.

**Status:** building. Capture (M1) is done; the normalizer and the ClickHouse tick
store (M2) are in review. Failure tests, checkpoints and dashboards (M3) come next.

## How it fits together

| Piece | What it does |
| --- | --- |
| `pmrt.capture` | Opens one WebSocket connection per 494 tokens (both tokens of a market on the same one), stamps and numbers every frame, writes it unparsed to `pm.raw.v1` |
| Redpanda | The broker: raw frames kept 6 hours, derived topics 48 hours, SASL on |
| `pmrt.normalize` | Rebuilds every order book from the raw topic, checks each change against Polymarket's own best prices and `seq`, publishes trades, top-of-book changes, per-minute depth, 15-minute books, gaps and market lifecycle events |
| `pmrt.sink` | Loads the derived topics into ClickHouse, committing offsets only after a successful insert; rejected rows go to `pm.dlq.v1` |
| ClickHouse | The tick store. Every row has an id computed from its content, and the tables keep one copy per id, so a replay or redelivery stores nothing twice |

## Run it

```bash
cp .env.example .env    # then set the two passwords: openssl rand -hex 24
docker compose up -d --wait
docker compose logs -f capture normalizer sink
```

Metrics are on `127.0.0.1:9108` (capture), `9109` (normalizer) and `9110` (sink).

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

CI also runs the integration tests against a real Redpanda and ClickHouse started from
`compose.yaml`, and pull requests that touch the pipeline run a 5-minute live smoke test
(`.github/workflows/smoke.yml`) that checks every stored row against what was published.
