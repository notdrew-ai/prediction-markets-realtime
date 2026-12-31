# Prediction Markets Realtime

**The question:** a week before kickoff, Polymarket's soccer totals, spreads and team totals that were
priced 40–50% won only 23–33% of the time
([my first project](https://github.com/notdrew-ai/prediction-markets-pipeline#results) found that). Do thin
order books explain it?

**So far:** five to seven days before kickoff, 96% of the books priced like that are over 10 cents wide, and in
68% of them nobody is bidding: the "price" is the middle between nothing and somebody asking 80 cents or
more ([52363717995](measurements/runs/52363717995.md)). Whether that explains the miss takes results. The
answer is due in the first days of February, calculated in a way that was
[written down](docs/adr/0035-the-method.md) before the first match was played.

**Running** 24/7 since December 22, 2026, on a small server for $11.95 a month. On December 31 it had the order
books of 439 soccer matches, all 214 of the next 6 days among them ([52987720932](measurements/runs/52987720932.md)), and
the last daily check of what it stores found no difference ([52985874529](measurements/runs/52985874529.md)).

## Demo

https://github.com/user-attachments/assets/cafc6d64-34cf-4bf7-9a86-02de1ba6173c

66 seconds of the platform on live data. The `demo` workflow filmed it on a GitHub runner,
running two lanes like the server, after 45 minutes of the live feed
([run 51149371832](measurements/runs/51149371832.md)).
First the Platform overview refreshes in real time. Then the Markets dashboard: a pointer
sweeps a market's price chart and clicks into another market, which Grafana loads in real
time. Every frame is a screenshot of Grafana, and the captions quote only what the
dashboards showed while they were on screen.

## What it is

WebSocket capture → broker → stream processing → tick store, with replay, checkpoints, monitoring, phone
alerts and a chaos test ([ADR 0016](docs/adr/0016-paid-vps.md) has the server).

My first project can't answer the question. It saves each market's best bid and ask once a day, and only once
$1,000 has been traded. A week before a match, hardly any of these markets have. So this platform captures
the order books live: every market once it has traded $1,000, which it looks up every 5 minutes, and in
soccer, whatever they've traded, match winners from the day they're listed and totals and spreads from 8
days before kickoff ([ADR 0033](docs/adr/0033-soccer-totals-and-spreads.md)). It rebuilds the books, keeps what
the answer needs for good, and proves that nothing it received goes missing unnoticed.

## The first finding: a week out, most of these books are empty

Every open soccer market of these kinds on December 28. The price is the one my first project used: the
middle of the best bid and the best ask, with an empty side counted as 0 or $1
([ADR 0034](docs/adr/0034-the-price-of-the-history.md)).

| Kickoff in | Markets | How many, in matches | Priced 40–50% | Of those, over 10 cents wide | Of those, nobody bids |
| --- | --- | ---: | ---: | ---: | ---: |
| 5 to 7 days | Totals, spreads, team totals, first-half totals | 1,855 in 52 | 938 | 96% | 68% |
| 5 to 7 days | Match winners | 104 in 52 | 51 | 90% | 0% |
| Under a day | Totals, spreads, team totals, first-half totals | 559 in 16 | 18 | 0% | 0% |
| Under a day | Match winners | 32 in 16 | 9 | 0% | 0% |

So in two of three of the markets that looked like a coin flip, nobody was buying. Somebody asked between 80
cents and a dollar, and the middle between that and nothing is the "price". On the last day that's gone
([run 52363717995](measurements/runs/52363717995.md), with the days between). Whether it explains why these
prices miss takes the results.

## What it proves

Every number comes from a run, most of them on GitHub's runners with the live feed, and each link
shows what that run printed. GitHub deletes a public repo's runs after 90 days, so the pages are
kept here, each with a link to its run ([ADR 0030](docs/adr/0030-what-a-run-printed.md)).

| | Result | Run |
| --- | --- | --- |
| **24/7 on the server** | Over Christmas, 53 hours: 7,488 messages a second, 12,169 in the busiest minute. Books were out of date 0.11% of the time; 99% of messages were processed within 3 s | [52313964864](measurements/runs/52313964864.md), [52766956116](measurements/runs/52766956116.md) |
| **Nothing lost, nothing stored twice** | Live, with every part killed (`kill -9`), the network cut and a power cut imitated: 13.3 million messages, and every table exactly what a replay of them gives | [52877836623](measurements/runs/52877836623.md) |
| **The server's own data, checked daily** | 35 minutes of every night are replayed and compared with what's stored, table by table. The first two nights: 13.5 million rows, no difference | [52985874529](measurements/runs/52985874529.md) |
| **Books rebuilt correctly** | In 24 hours on the server the best prices equal Polymarket's own after all 1.24 billion changes to a book, and every level does in all 1.24 million whole books | [52862053740](measurements/runs/52862053740.md) |
| **Latency** | From Polymarket's own time until stored, in those 53 hours: p50 0.9 s, p99 7.1 s. 1.6% took over 5 s, most of it before the server had them | [52766956116](measurements/runs/52766956116.md) |
| **Every market's result** | 18,561 markets closed in the server's first six days, and what each of them paid is stored | [52313990294](measurements/runs/52313990294.md) |
| **Backups that restore** | The week's full backup and the changes since, from the bucket into an empty database: 2.8 million rows, all eight tables identical, in 146 s | [51631711755](measurements/runs/51631711755.md) |
| **A dead server rings my phone** | With everything stopped on purpose, a check outside it rang after 6 min 19 s, and gave the all-clear 21 s after the restart | [51364727420](measurements/runs/51364727420.md) |

## The dashboards

![The Markets dashboard: totals across markets, the most traded markets, and one market's price by outcome, volume, spread, liquidity and latest trades](docs/images/markets.png)

The **Markets** dashboard 25 minutes into a live run on a GitHub runner ([run 50582392167](measurements/runs/50582392167.md)): 15.8K markets named, 15.1K trades worth $548K. Clicking a market in the table shows it below. Here that's a Texas Tech vs. Miami (FL) game that went from about even to 99% Miami in those 25 minutes. Grafana reads ClickHouse as a read-only user.

![The Platform overview dashboard: frames in, connections, normalizer lag, rows stored, alerts and disk, then capture and normalizer details](docs/images/overview.png)

The top of the **Platform overview**, from the next run ([run 50584812900](measurements/runs/50584812900.md)): about 6.9K messages a second in on 64 connections, the normalizer 61 ms behind capture, 2.9K rows a second stored, no alerts firing. Both pictures come from the `screenshots` workflow, which runs the whole stack on live data and photographs the dashboards.

## How it fits together

```mermaid
flowchart LR
    WS["Polymarket market WebSocket"] -->|"≤494 tokens a connection,<br/>each market on one"| CAP["capture"]
    CAP -->|"raw frames, numbered"| RAW[("pm.raw.v1<br/>one partition, 6 h")]
    RAW --> NORM["normalizer<br/>books in memory, checkpoints"]
    NORM --> OUT[("trades, top of book,<br/>1-min depth, 15-min books,<br/>hourly liquidity, gaps,<br/>lifecycle, names")]
    NORM -->|"unreadable"| DLQ[("pm.dlq.v1")]
    OUT --> SINK["sink"] --> CH[("ClickHouse")]
    CAP & NORM & SINK -.->|"metrics"| PROM["Prometheus,<br/>Alertmanager, Grafana"]
    CH -.->|"read-only user"| PROM
    CH -->|"daily"| B2[("private bucket")]
```

| Piece | What it does |
| --- | --- |
| `pmrt.capture` | Opens one WebSocket per group of markets (≤ 494 tokens, a market's tokens together), stamps and numbers every frame, and writes it unparsed to `pm.raw.v1`. Lists the markets again every 5 minutes, and writes their names, and what each one paid once it closed, to the raw topic too (ADRs [0014](docs/adr/0014-market-names.md) and [0029](docs/adr/0029-results-from-the-listing.md)). After a restart it reconnects from the last list |
| Redpanda | The broker, with SASL on. The raw topic has one partition, so its order is capture's receive order (replays need it), kept 6 hours or 40 GiB. Derived topics are kept 12 hours |
| Lanes | Two on the server. Optional: `LANES=2` splits the markets in two by a hash of their id, each half with its own capture, raw topic and normalizer, so each stage can use two cores. Every lane keeps the one-partition order ([ADR 0017](docs/adr/0017-lanes.md)) |
| `pmrt.normalize` | Rebuilds every order book, checks it against `seq` and Polymarket's own best prices, and on every level whenever Polymarket sends a whole book ([ADR 0038](docs/adr/0038-every-level.md)), and publishes trades, top-of-book changes, per-minute depth, 15-minute books, hourly liquidity, gaps, what was received each minute, market events and each outcome's name. Saves a checkpoint every 5 minutes, so a restart doesn't replay the buffer |
| `pmrt.sink` | Loads the derived topics into ClickHouse, committing offsets only after the insert. Rows ClickHouse rejects go to `pm.dlq.v1` |
| ClickHouse | The tick store. Each table's sorting key is the row's identity, so a replay or redelivery stores a row once. The detail expires after weeks; what the analysis needs is kept for good, behind one view: every resolved market's books from 7, 6, 3 and 1 days before its end, with what it paid ([ADR 0020](docs/adr/0020-kept-for-analysis.md)). A daily count per lane says how complete each day is ([ADR 0022](docs/adr/0022-completeness.md)) |
| `pmrt.backup` | Every day, the tables kept for good go to a private bucket: in full once a week, and only what changed on the days between. Each backup is restored into a scratch database and compared, table by table, before it counts ([ADR 0024](docs/adr/0024-backups.md)) |
| Monitoring | Prometheus, 33 alerts each with a [runbook](docs/runbook.md) section, Alertmanager, alerts to a phone through the ntfy app, a check outside the server that rings it when the whole server goes quiet ([ADR 0015](docs/adr/0015-phone-alerts.md)), and two generated Grafana dashboards: the platform (from Prometheus) and the markets (prices, trades and liquidity per market, from ClickHouse through a read-only user) |

## How it's checked

- **`pmrt.verify_raw`** reads the raw topic back. Every session must be numbered 1..N with nothing missing or repeated, and match capture's own count.
- **`pmrt.verify_store`** replays the raw topic through the normalizer's own code and compares, per table, the number of distinct rows and a fingerprint of their identities with ClickHouse. It reads no service's counters, so it holds across crashes.
- **`pmrt.verify_live`** does the same on the server, every day, for 35 minutes of the last night: it starts from a checkpoint from before them, replays both lanes, and compares every table. A difference rings my phone ([ADR 0037](docs/adr/0037-the-daily-check.md)). So does a hole in the numbers that capture gives its records, at any time ([ADR 0041](docs/adr/0041-the-first-message-goes-alone.md)).
- **The chaos test** (`scripts/chaos.sh`) runs everything from compose on live data, with two lanes like the server, and breaks each part in turn, both lanes at once included. Then both checks above must pass, and the alerts must behave: the outages must raise their alerts and deliver them, all the way to a phone channel (a throwaway ntfy topic, read back after), and no alert that means lost data may fire.
- **Every pull request** that touches the pipeline runs a 5-minute live smoke test (twice: with one lane and with two), integration tests against a real Redpanda and ClickHouse, and the alert rules' unit tests. The smoke test also checks that every token stored has a name, that three markets decided long ago come out as they were decided, and that every query of the Markets dashboard returns rows through Grafana.

## How I built this

My first project, a [daily Polymarket pipeline](https://github.com/notdrew-ai/prediction-markets-pipeline), left the question at the top of this page. It can't answer it: it looks once a day, and only at markets that have traded $1,000. So this platform captures the order books live, and proves with measurements instead of claims that nothing it receives goes missing unnoticed.

I built it with Claude (Anthropic's AI), which wrote most of the code, tests and docs. I owned the what and the why: the goal, the rules, the big calls, and the sign-off on every change. The design decisions and their reasoning are in [docs/adr](docs/adr).

- **Rules:** every number here comes from a linked run; public data only, within its terms, for analysis and never trading; no secrets in Git.
- **Calls:** a tested MVP before a read API; a public repo; alerts to my phone.
- **Gate:** I merged every pull request myself, and every pipeline change ran live on Polymarket's feed before it merged.

What went wrong, and what changed:

- The first capture got every update twice: dealing tokens out one at a time split markets across connections. Keeping each market on one connection cut the same test from 570 to 235 messages a second ([ADR 0001](docs/adr/0001-source-universe-and-sharding.md)).
- The first chaos test failed: after capture restarted, replays applied some updates out of order. The raw topic now has one partition, so it keeps capture's order ([ADR 0007](docs/adr/0007-raw-topic.md)), and the chaos test passes on `main` ([50522167745](measurements/runs/50522167745.md)).
- About a hundred connections a day were closed because they had stopped answering, and I took them for dead. The first full day's count showed that data had kept coming, 45 seconds late, so the record of those gaps started 45 seconds late as well. A gap now starts at the time of the last update ([ADR 0022](docs/adr/0022-completeness.md)).
- On its first night the server fell 10 to 30 s behind for a moment. A slow disk was the obvious
  suspect, and the wrong one: its own numbers showed a quick disk, and a rented machine that gave it
  up to a quarter less CPU time for half a minute after every fifth minute
  ([ADR 0016](docs/adr/0016-paid-vps.md)).
- On the evening after Christmas a fifth of the updates came over a second late. I blamed the rented
  machine again, but this time I had every step on the way in counted. One of the server's six CPUs took
  in every network packet, and had dropped 154,000 of them in 34 hours. That's fixed, and it was the
  smaller part: the rest follows the CPU time the provider gives, half hour by half hour
  ([ADR 0031](docs/adr/0031-a-cpu-for-the-card.md)).
- The first fix for a slow broker looked 13 times better in the one number it was judged by, and
  made the data arrive later. The delay is now measured until the broker has every row
  ([ADR 0026](docs/adr/0026-commit-when-delivered.md)).
- For two weeks I'd have recorded the wrong markets. My first project had put the miss down to "Will this team
  win?", because it sorted markets by the league in their address. Sorted by what's being asked, those are fine,
  and totals and spreads are the ones that miss. Hardly any of them has traded $1,000 a week before a match, so
  the store had almost none of their books. They're captured from 8 days before kickoff now, since a week
  before the first match that counts ([ADR 0033](docs/adr/0033-soccer-totals-and-spreads.md)).
- The first restore drill failed. It asked for the newest backup, and there wasn't a finished one: the
  first was a folder of small files that took 8 minutes to upload. A backup is one file now, and counts
  only once it has been restored and compared ([ADR 0024](docs/adr/0024-backups.md)).
- After the whole server had been shut down and started again, four of its 108 connections went on with the books
  from before, and nothing said so. Only 104 of them had a gap on record, and that's how it showed. The broker had
  refused the first messages while it was still starting, and its client library reported them as delivered. Now
  the first message goes alone, and a record that never arrives rings my phone
  ([ADR 0041](docs/adr/0041-the-first-message-goes-alone.md)).
- In the server's first days, half of the markets that closed were never announced to it, though no
  connection had been down. One message that didn't ask for announcements switched them off for
  others on the same connection. Every result is looked up now, which can't miss one
  ([ADR 0029](docs/adr/0029-results-from-the-listing.md)).

## Known limits

- **One server, one disk.** If it dies, what came in since the last daily backup is gone.
- **Shared CPUs.** The provider gives the server less CPU time on some evenings, and then updates come late: 8% of
  them by over 5 seconds on the Saturday after Christmas ([52180230515](measurements/runs/52180230515.md)).
- **Markets are looked up every 5 minutes.** One that passes $1,000 just before it closes is missed: 666 of
  the 3,764 that closed on December 29, all but 2 of them on where a coin's price is minutes later
  ([52862997594](measurements/runs/52862997594.md)).
- **"$1,000 traded" is Polymarket's count,** which takes a share for a dollar. In dollars paid it's about $540 in the
  usual case ([52361503439](measurements/runs/52361503439.md)).
- **A restart of the server** costs about two minutes on every connection, and a deploy about 40 seconds.
- **The containers have no memory limits.**

## Run it

```bash
cp .env.example .env                        # then set the passwords: openssl rand -hex 24
docker compose build capture                # one image for every Python service
docker compose up -d --wait                 # broker, ClickHouse, capture, normalizer, sink
docker compose --profile monitoring up -d   # Grafana on 127.0.0.1:3000 (platform, markets), Prometheus on :9090
# two lanes: LANES=2 in .env, then add --profile lanes to both "up" commands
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
uv run python scripts/keep_runs.py    # keep what the runs that the docs link to printed (needs gh)
```

## License

[MIT](LICENSE), for the code. The market data is Polymarket's, under its own terms.
