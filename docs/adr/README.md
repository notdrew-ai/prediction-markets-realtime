# Architecture decision records

One file per decision that shapes the platform: the context, what was decided, what it
costs, and the measurement behind it. Numbers link to what the run they come from printed
([0030](0030-what-a-run-printed.md)).

| ADR | Decision |
| --- | --- |
| [0001](0001-source-universe-and-sharding.md) | Polymarket's market channel; markets with $1,000+ volume; connections grouped by market |
| [0002](0002-hosting.md) | One Oracle Cloud Always Free Arm VM, Docker Compose (superseded by 0016) |
| [0003](0003-store-derived-data.md) | Store derived data and keep raw messages only in a 6-hour buffer |
| [0004](0004-broker.md) | Redpanda, single node |
| [0005](0005-tick-store.md) | ClickHouse, with each row's identity as its sorting key |
| [0006](0006-delivery-and-dedup.md) | At-least-once delivery, idempotent storage |
| [0007](0007-raw-topic.md) | The raw topic: one partition, records numbered per session |
| [0008](0008-processing-in-python.md) | Processing in Python |
| [0009](0009-contracts-and-dlq.md) | A contract per topic; bad messages to a dead-letter topic |
| [0010](0010-broker-access.md) | SASL/SCRAM on the broker, set up over loopback |
| [0011](0011-checkpoints.md) | Normalizer checkpoints |
| [0012](0012-monitoring.md) | Metrics read at scrape time; alerts tested by breaking things |
| [0013](0013-capture-restarts.md) | Capture reconnects from its last market list |
| [0014](0014-market-names.md) | Market names go through the raw topic |
| [0015](0015-phone-alerts.md) | Alerts reach a phone through ntfy, and a check outside the server rings it when the server goes quiet |
| [0016](0016-paid-vps.md) | A small paid VPS (Contabo, $11.95 a month), after Oracle's free tier stayed full |
| [0017](0017-lanes.md) | Lanes: the markets split by a hash of their id, each slice with its own capture, raw topic and normalizer |
| [0018](0018-approved-deploys.md) | Deploys run from GitHub Actions, each one approved on a phone, with a key that can do nothing else |
| [0019](0019-soccer-from-listing.md) | Soccer's match-winner markets are captured from the day they're listed, whatever their volume (superseded by 0033) |
| [0020](0020-kept-for-analysis.md) | Hourly liquidity and the books from before markets end are kept for good, the rest for less, to fit the disk |
| [0021](0021-reading-in-rounds.md) | Capture reads its connections together, every 10 ms, with a WebSocket reader written in C |
| [0022](0022-completeness.md) | How complete each day is, per lane, counted from the data and kept next to it |
| [0023](0023-own-account.md) | The platform runs as an account of its own, and root can't log in |
| [0024](0024-backups.md) | The tables kept for good are backed up every day, off the server, and each backup is restored and compared before it counts |
| [0025](0025-rounds-as-messages.md) | What capture reads together travels to the normalizer as one message |
| [0026](0026-commit-when-delivered.md) | The normalizer goes on while the broker takes its rows in, and commits once it has them |
| [0027](0027-five-on-the-way.md) | Capture has at most five messages on their way to the broker, and larger ones while it's slow |
| [0028](0028-after-the-slow-half-minute.md) | The rows a minute leaves behind are written once the server's slow half minute is over |
| [0029](0029-results-from-the-listing.md) | What a market paid is asked for once it has closed, instead of waiting for an announcement that can be missed |
| [0030](0030-what-a-run-printed.md) | What the linked runs printed is kept in the repo, because GitHub deletes them after 90 days |
| [0031](0031-a-cpu-for-the-card.md) | One CPU of the server only takes packets in, because what arrives while it is busy is lost |
| [0032](0032-deploys-wait.md) | A deploy restarts nothing around a quarter hour, when the books are stored |
| [0033](0033-soccer-totals-and-spreads.md) | Soccer's totals and spreads are captured from listing too, because they're the ones whose prices miss |
| [0034](0034-the-price-of-the-history.md) | The one query has the price of Polymarket's own history, with an empty side as 0 or $1 |
| [0035](0035-the-method.md) | How the question will be answered, written down before the first match of the sample is played |
| [0036](0036-after-a-power-cut.md) | A power cut loses nothing that the broker has: it answers once a message is on the disk, and after a restart of the server the sink reads the last 15 minutes again |
| [0037](0037-the-daily-check.md) | Every day the store is checked against a replay of what was received |
| [0038](0038-every-level.md) | Whole books from Polymarket are compared with the rebuilt ones on every level, not only the best |
| [0039](0039-lost-time.md) | Lost time is counted from the gaps, over all connections and the whole day |
| [0040](0040-what-a-merge-needs.md) | A merge needs the live test and an up-to-date branch; the platform's goal has an alert; updates come once a month |
| [0041](0041-the-first-message-goes-alone.md) | After a start, capture's first message goes alone, because a broker that's still starting can lose it without a word; a record that never arrives is noticed |
