# Prediction Markets Realtime

A real-time market data platform over Polymarket's public order-book WebSocket. Capture
→ broker → stream processing → tick store, with replay, checkpoints, monitoring and a
chaos test. It's the streaming companion to the [Prediction Markets Pipeline](https://github.com/notdrew-ai/prediction-markets-pipeline),
which loads the same markets once a day.

**Status:** the platform is built and tested on live data on GitHub-hosted runners: capture
(M1), books and the tick store (M2), failure tests, checkpoints and monitoring (M3), and
market names, dashboards and phone alerts (M4). Since 2026-12-22 it runs 24/7 on a small
paid VPS ([ADR 0016](docs/adr/0016-paid-vps.md)), after Oracle's free tier stayed full. That
host's cores are slower than the runners', so the markets are split into two lanes there
([ADR 0017](docs/adr/0017-lanes.md)): with one lane, 15% of the records took the normalizer
more than 5 s, and with two, 0.5%.

## Demo

https://github.com/user-attachments/assets/cafc6d64-34cf-4bf7-9a86-02de1ba6173c

66 seconds of the platform on live data. The `demo` workflow filmed it on a GitHub runner,
running two lanes like the server, after 45 minutes of the live feed
([run 51149371832](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51149371832)).
First the Platform overview refreshes in real time. Then the Markets dashboard: a pointer
sweeps a market's price chart and clicks into another market, which Grafana loads in real
time. Every frame is a screenshot of Grafana, and the captions quote only what the
dashboards showed while they were on screen.

## What's measured

Every number comes from a run you can open; runners are 2 vCPUs shared by every service.

| | Result | Run |
| --- | --- | --- |
| The feed | 16,102 markets, 32,204 tokens on 66 connections; 11,040 messages a second on average (p99 15,327), ~568 GB of JSON a day | [50386014868](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/50386014868) |
| Nothing lost from capture to the broker | 3,579,697 records numbered by capture, 3,579,697 on the broker, none missing or repeated | [50389547992](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/50389547992) |
| Six failures in one run | Normalizer, sink and capture killed with `kill -9`, ClickHouse down 3 minutes, capture's network cut for 60 s, Redpanda restarted: 15,838,957 raw records, none missing or repeated inside a session, and ClickHouse held exactly the rows a replay of the raw topic implies, in all six tables | [50427894064](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/50427894064) |
| Restarts | Capture streams again 14 s after a `kill -9` (it used to list every market first: gaps averaged 109 s, now 28 s), and the normalizer resumes from its checkpoint instead of replaying the buffer | [50442316329](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/50442316329) |
| Books rebuilt correctly | The rebuilt best bid and ask equal the ones Polymarket sends with each change on 5,819,852 of 5,819,852 messages | [50394243182](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/50394243182) |
| Latency | Polymarket's event time to stored: p50 0.70 s, p99 1.37 s at 15,600 records a second (that includes Polymarket's own lag, which varies: on some later runs its p99 alone was 10–30 s) | [50430117746](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/50430117746) |
| Storage | ~3.9 GB a day of derived data (top of book at 6.2 bytes a row); the retention plan fits a 200 GB disk | [50423646617](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/50423646617) |

## The dashboards

![The Markets dashboard: totals across markets, the most traded markets, and one market's price by outcome, volume, spread, liquidity and latest trades](docs/images/markets.png)

The **Markets** dashboard 25 minutes into a live run on a GitHub runner ([run 50582392167](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/50582392167)): 15.8K markets named, 15.1K trades worth $548K. Clicking a market in the table shows it below. Here that's a Texas Tech vs. Miami (FL) game that went from about even to 99% Miami in those 25 minutes. Grafana reads ClickHouse as a read-only user.

![The Platform overview dashboard: frames in, connections, normalizer lag, rows stored, alerts and disk, then capture and normalizer details](docs/images/overview.png)

The top of the **Platform overview**, from the next run ([run 50584812900](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/50584812900)): about 6.9K messages a second in on 64 connections, the normalizer 61 ms behind capture, 2.9K rows a second stored, no alerts firing. Both pictures come from the `screenshots` workflow, which runs the whole stack on live data and photographs the dashboards.

## How it fits together

```mermaid
flowchart LR
    WS["Polymarket market WebSocket"] -->|"66 connections × ≤494 tokens,<br/>each market on one"| CAP["capture"]
    CAP -->|"raw frames, numbered"| RAW[("pm.raw.v1<br/>one partition, 6 h")]
    RAW --> NORM["normalizer<br/>books in memory, checkpoints"]
    NORM --> OUT[("trades, top of book,<br/>1-min depth, 15-min books,<br/>gaps, lifecycle, names")]
    NORM -->|"unreadable"| DLQ[("pm.dlq.v1")]
    OUT --> SINK["sink"] --> CH[("ClickHouse")]
    CAP & NORM & SINK -.->|"metrics"| PROM["Prometheus,<br/>Alertmanager, Grafana"]
    CH -.->|"read-only user"| PROM
```

| Piece | What it does |
| --- | --- |
| `pmrt.capture` | Opens one WebSocket per group of markets (≤ 494 tokens, a market's tokens together), stamps and numbers every frame, and writes it unparsed to `pm.raw.v1`. Lists the markets again every 5 minutes, writes their names to the raw topic too ([ADR 0014](docs/adr/0014-market-names.md)), and after a restart reconnects from the last list |
| Redpanda | The broker, with SASL on. The raw topic has one partition, so its order is capture's receive order (replays need it), kept 6 hours or 40 GiB. Derived topics are kept 24 hours |
| Lanes | Optional: `LANES=2` splits the markets in two by a hash of their id, each half with its own capture, raw topic and normalizer, so each stage can use two cores. Every lane keeps the one-partition order ([ADR 0017](docs/adr/0017-lanes.md)) |
| `pmrt.normalize` | Rebuilds every order book, checks it against `seq` and Polymarket's own best prices, and publishes trades, top-of-book changes, per-minute depth, 15-minute books, gaps, market events and each outcome's name. Saves a checkpoint every 5 minutes, so a restart doesn't replay the buffer |
| `pmrt.sink` | Loads the derived topics into ClickHouse, committing offsets only after the insert. Rows ClickHouse rejects go to `pm.dlq.v1` |
| ClickHouse | The tick store. Each table's sorting key is the row's identity, so a replay or redelivery stores a row once |
| Monitoring | Prometheus, 26 alerts each with a [runbook](docs/runbook.md) section, Alertmanager, alerts to a phone through the ntfy app, and two generated Grafana dashboards: the platform (from Prometheus) and the markets (prices, trades and liquidity per market, from ClickHouse through a read-only user) |

## How it's checked

- **`pmrt.verify_raw`** reads the raw topic back. Every session must be numbered 1..N with nothing missing or repeated, and match capture's own count.
- **`pmrt.verify_store`** replays the raw topic through the normalizer's own code and compares, per table, the number of distinct rows and a fingerprint of their identities with ClickHouse. It reads no service's counters, so it holds across crashes.
- **The chaos test** (`scripts/chaos.sh`) runs everything from compose on live data and breaks each part in turn. Then both checks above must pass, and the alerts must behave: the outages must raise their alerts and deliver them, all the way to a phone channel (a throwaway ntfy topic, read back after), and no alert that means lost data may fire.
- **Every pull request** that touches the pipeline runs a 5-minute live smoke test (twice: with one lane and with two), integration tests against a real Redpanda and ClickHouse, and the alert rules' unit tests. The smoke test also checks that every token stored has a name, and runs every query of the Markets dashboard through Grafana, which must return rows.

## How I built this

My first project, a [daily Polymarket pipeline](https://github.com/notdrew-ai/prediction-markets-pipeline), left a question it couldn't answer: did thin order books make soccer markets priced near 47% a week out win only 18–35% of the time? A once-a-day snapshot can't see order books. So this platform captures all of them live without losing any, and it proves that with measurements instead of claims.

I built it with Claude (Anthropic's AI), which wrote most of the code, tests and docs. I owned the what and the why: the goal, the rules, the big calls, and the sign-off on every change. The design decisions and their reasoning are in [docs/adr](docs/adr).

- **Rules:** every number here comes from a linked run; public data only, within its terms, for analysis and never trading; no secrets in Git.
- **Calls:** a tested MVP before a read API; a public repo; alerts to my phone.
- **Gate:** I merged every pull request myself, and every pipeline change ran live on Polymarket's feed before it merged.

What went wrong, and what changed:

- The first capture got every update twice: dealing tokens out one at a time split markets across connections. Keeping each market on one connection cut the same test from 570 to 235 messages a second ([ADR 0001](docs/adr/0001-source-universe-and-sharding.md)).
- The first chaos test failed: after capture restarted, replays applied some updates out of order. The raw topic now has one partition, so it keeps capture's order ([ADR 0007](docs/adr/0007-raw-topic.md)), and the chaos test passes on `main` ([50522167745](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/50522167745)).
- The first dashboard picture showed the normalizer a flat 11.6 s behind while it was keeping up. The rule compared two different clocks; it now measures at scrape time ([bc4af10](https://github.com/notdrew-ai/prediction-markets-realtime/commit/bc4af10baf5866c1b5e2e8c326b8e5732762ab14)), and the picture above shows 61 ms.

## Run it

```bash
cp .env.example .env                        # then set the passwords: openssl rand -hex 24
docker compose up -d --wait                 # broker, ClickHouse, capture, normalizer, sink
docker compose --profile monitoring up -d   # Grafana on 127.0.0.1:3000 (platform, markets), Prometheus on :9090
# two lanes: LANES=2 in .env, then add --profile lanes to both commands
```

Every port is bound to 127.0.0.1. On a server, reach Grafana through an SSH tunnel.

## Measure first

`pmrt.measure` is a read-only capture that sizes the feed before anything is built on it:
event rates, message sizes, latency against each event's own timestamp, the burst after
subscribing, and how many tokens one connection can carry (books stop arriving above ~500).
It writes one JSON summary of aggregates; no raw messages are kept. The summaries are
in [`measurements/`](measurements/).

```bash
uv sync
uv run python -m pmrt.measure --minutes 30 --out out/summary.json
```

## Data source and terms

Polymarket's market channel is public and needs no account. This project is analytics
only: no trading, and no raw data republished (only aggregates and small samples go in
Git). Polymarket's Terms of Use (effective 2026-08-11) were checked on 2026-12-17.
Kalshi data stays out without written permission.

## Development

```bash
uv sync                 # Python 3.12, pinned by uv.lock
uv run pytest           # unit tests, with a local fake of the market channel
uv run ruff check . && uv run ruff format --check .
uv run python scripts/dashboards.py   # regenerate the Grafana dashboards after editing them
```

## License

[MIT](LICENSE), for the code. The market data is Polymarket's, under its own terms.
