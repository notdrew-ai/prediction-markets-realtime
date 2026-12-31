# Runbook

One section per alert in `docker/monitoring/prometheus/rules/pmrt.yml`: what it means,
what to look at first, and what usually fixes it. Every alert links here.

Commands run on the host from the repository's folder. Grafana's **Platform overview**
dashboard (127.0.0.1:3000, through an SSH tunnel on the VM) shows most of what's below.

```bash
docker compose ps                                   # what's running, what's restarting
docker compose logs --tail 100 capture              # or normalizer, sink, redpanda, clickhouse
docker compose --profile monitoring logs alertlog   # alerts received so far
curl -s 127.0.0.1:9108/metrics | grep ^pmrt_        # capture's (9109 normalizer, 9110 sink, 9111 backup, 9112 verifier)
```

Severity: **critical** means data is being lost or soon will be; **warning** means
something is degraded and needs a look within hours. A critical alert holds back its own
warning, and an alert a down service explains is held back while that service is down.

**On your phone:** with `NTFY_TOPIC` set in `.env`, every critical and warning alert, and
its resolution, also arrives as a notification from the ntfy app; tapping it opens the
alert's section here. Critical alerts use ntfy's highest priority, warnings high.
[infra/README.md](../infra/README.md#alerts-to-your-phone) has the setup. The alert log's
own log says at start whether it sends to ntfy (never the topic), and logs every message
it couldn't send. One alert doesn't come from the server: healthchecks.io says "... is
DOWN" when the server itself has gone quiet ([below](#the-server-went-quiet)).

**From your phone:** Actions → **Server** → `status` shows the containers and the main
numbers, and `deploy` starts whatever is stopped, each after you approve the run.

**Lanes** ([ADR 0017](adr/0017-lanes.md)): with `LANES=2` in `.env`, lane 0 is the
`capture` and `normalizer` services and lane 1 is `capture-lane1` and `normalizer-lane1`
(metrics on 9118 and 9119), so add `--profile lanes` to the commands above. Alerts about
capture and the normalizer carry a `lane` label: look at that lane's services. To go back
to one lane, set `LANES=1`, stop lane 1 (`docker compose --profile lanes stop
capture-lane1 normalizer-lane1`), then deploy; about half the markets move lane either
way, and their books rebuild from fresh snapshots.

## TargetDown

Prometheus couldn't scrape a service for a minute: it's stopped, restarting in a loop, or
unreachable.

- `docker compose ps`: is it up, and how many restarts? `docker compose logs --tail 200 <service>`.
- Capture down: no data is being received. Each connection's gap is recorded when it comes back.
- Normalizer or sink down: nothing is lost (the broker keeps 6 hours of raw records and 12 of
  derived rows); they catch up when restarted.
- ClickHouse down: the sink retries until it's back, then catches up.
- Start it again with `docker compose up -d <service>`; if it keeps exiting, the log's last
  lines say why (a full disk and a bad `.env` are the usual causes).

## CaptureNotStreaming

A lane's capture is up but has received no frames for 5 minutes (the `lane` label says
which; another lane streaming doesn't hide it).

- `docker compose logs --tail 100 capture`: is it stuck listing markets (Polymarket's
  Gamma API down or slow), or are connections opening and closing?
- Check Polymarket's status and whether the market WebSocket address still answers.
- A restart (`docker compose restart capture`) re-lists the markets and reconnects.

## CaptureConnectionsDown

More than 10% of the WebSocket connections have been closed for 2 minutes. Capture
reconnects with backoff, so this means reconnecting keeps failing.

- Closes by reason (Grafana, or `pmrt_capture_closes_total`): `1006` is the network, and others
  come from Polymarket's server. `4000 no PONG` is a connection that didn't answer for 30 seconds,
  and says what still arrived meanwhile. `nothing arrived`: it was dead. `packets not read`: capture is
  short of CPU. `but other frames`: it had fallen behind (SourceLagging).
- Check the host's network and Polymarket's status.

## CaptureOverflowing

Redpanda hasn't answered for the last five messages, and capture is holding the next ones in
memory (up to 768 MB, some two minutes of a busy evening, then it drops). Usually Redpanda is
down, restarting, out of disk or on a slow disk ([ADR 0027](adr/0027-five-on-the-way.md)).

- `docker compose ps redpanda`, `docker compose logs --tail 100 redpanda`.
- Watch `pmrt_capture_sink{stat="overflow_bytes"}`: it should fall to 0 once the broker is back.

## CaptureDroppingRecords

The overflow filled up and capture dropped records: those messages are lost for good.
Gaps are recorded for the affected connections.

- Fix what stopped the broker (see CaptureOverflowing) first.
- Note the time span in the incident log: the stored data has a hole there.

## CaptureDeliverySlow

The slowest 1% of records take more than 5 s to be acknowledged by Redpanda. The broker
is overloaded or the host's disk is slow.

- Host CPU and disk in Grafana; `docker stats` for who is using the cores.

## UniverseRefreshStale

Capture hasn't refreshed the market list for 30 minutes (it does every 5), so new markets
aren't being subscribed. Usually Polymarket's Gamma API is failing.

- `docker compose logs capture | grep -i universe`.

## ResultsOverdue

More than 100 markets have closed, and for two hours capture hasn't found out what they paid. It
asks Polymarket's Gamma API for each of them after every listing
([ADR 0029](adr/0029-results-from-the-listing.md)). Until it knows, those markets are missing from
`pm.resolved_markets`.

- `docker compose logs capture | grep -i result`: is the API refusing the question, or down?
- If it answers, a field may have changed: `paid` in `src/pmrt/capture/results.py` says which it reads.
- A market that's still open isn't counted, though it left the listing: a match that was put off.
- Nothing is lost while this lasts. The list is kept for 30 days, restarts included, and all of it is
  asked for again every 5 minutes.
- If the list itself is lost, `infra/vm/missing-results.sh` makes a new one from the markets that the
  store has no result for. Every deploy does that too.

## NormalizerBehind

The newest record a lane's normalizer has processed was received by capture more than 2
minutes ago (warning) or 15 minutes ago (critical), while that lane's capture is streaming
(the `lane` label says which).

- CPU: each lane's normalizer is one process on one core; `pmrt:process_cpu:cores` near
  1.0 for a lane means it's at its limit. More lanes (ADR 0017) spread the work, if the host has
  cores to spare.
- Right after a restart it's expected for a few minutes: it resumes from its checkpoint.
- For half a minute after every fifth minute the server is given less CPU time
  ([ADR 0016](adr/0016-paid-vps.md)), and a few seconds behind are normal then. For more than that,
  `measure` shows the slowest moments, 15 seconds at a time, next to the CPU time the server was given
  (`the_slowest_moments_by_15_seconds`). If it was given little, that's on the provider's side: ask for
  a quieter machine, or rent one with CPUs of its own.
- A slow broker doesn't show here: the normalizer goes on without waiting for it
  ([ADR 0026](adr/0026-commit-when-delivered.md)). It shows in
  `pmrt:normalizer_receive_to_delivered_seconds:p99`. Rows the broker hasn't taken after a minute
  stop the service, which starts again from its checkpoint.
- Raw records are kept 6 hours: behind for longer than that would lose data.

## NormalizerSlow

For 10 minutes, one in a hundred of a lane's messages took more than 5 seconds from capture receiving them
until the broker had every row made of them. That's the platform's goal, and it's missed. Nothing is lost:
the raw records are kept 6 hours, and NormalizerBehind rings long before that's used up.

- After a deploy or a restart it catches up, which takes a few minutes. Wait for it.
- `measure` over the time shows which step was slow: `acknowledged_by_the_broker` (capture to the broker),
  `processed_by_the_normalizer`, `with_all_its_rows_in_the_broker`.
- If the normalizer's own CPU is near one core (`pmrt:process_cpu:cores{job="normalizer"}`), the lane has more
  messages than it can take: a third lane is what helps ([ADR 0017](adr/0017-lanes.md)).
- If not, the host was short of CPU: see [NormalizerBehind](#normalizerbehind).

## RawRecordsMissing

Capture numbers every record, and the normalizer saw one skip some: they were lost on the way, and never
reached the raw topic ([ADR 0041](adr/0041-the-first-message-goes-alone.md)). It has recorded a gap
for those connections, and their books count as out of date until Polymarket sends each one whole again.

- `docker compose logs capture | grep -e "delivery failed" -e dropped` (and `capture-lane1`): did it know?
  Dropped means that the broker was away for too long: see CaptureOverflowing.
- If capture didn't start again by itself, `docker compose restart capture capture-lane1` gets every book new.
- It rings for 15 minutes. `pmrt_normalizer_raw_records_missing_total` has how many there were, and
  `pm.gaps` which connections and when (`records lost before the broker`).

## NormalizerStalled

A lane's normalizer processed nothing for 3 minutes while that lane's capture streams (the
`lane` label says which).

- `docker compose logs --tail 100 normalizer`: a stuck consumer or a crash loop.
- `docker compose restart normalizer`; it resumes from its checkpoint.

## SourceLagging

1% of price changes reach capture more than 30 s after Polymarket's own timestamp on
them, for 10 minutes. Usually Polymarket's side (a slow feed, or a burst), sometimes the
host (capture short of CPU, so frames wait in the socket).

- `pmrt_capture_unread_bytes`: megabytes that stay there mean that capture is too slow to read what
  arrives. Look at its CPU (`pmrt:process_cpu:cores{job="capture"}`) and the host's load.
- `rate(pmrt_capture_packets_out_of_order_total[5m]) / rate(pmrt_capture_packets_total[5m])`: over 1%
  means that packets get lost on the way here, so everything behind them waits. That's the host's
  network, or its machine. Actions → **Server** → `profile` with `network` shows which step on this
  server drops them: the card, the kernel's queue for a CPU, or TCP. Its first line should say that the
  last CPU takes packets in. If it doesn't, `infra/vm/network.sh` isn't in effect (ADR 0031): deploy
  again. If nothing here drops them, they got lost before the server took them in.
- If both are low, it's the source: note the span. The data is late, not lost. A connection that's
  over 30 seconds behind is opened again, which leaves a gap.

## SourceGaps

More than 20 gaps were recorded in 5 minutes: many connections closed (or capture
restarted) at once. Books are rebuilt from fresh snapshots, so the data recovers, but the
gap spans may be missing updates.

- Usually follows CaptureConnectionsDown, a capture restart, or a host network blip.
- `SELECT reason, count(), sum(seconds) FROM pm.gaps WHERE time > now() - INTERVAL 1 HOUR GROUP BY reason`.

## BooksDisagree

More than 1% of rebuilt books disagree with the best prices Polymarket sends with each
change. Either updates are being missed or the book logic has a bug.

- Look for seq gaps (`pmrt_normalizer_seq_missing_updates_total`) and recent deploys.
- A replay check (`python -m pmrt.normalize.check`) compares every book in detail.
- `measure` says how many whole books from Polymarket were the same on every level, and how the others differ
  (`books_against_polymarkets_own`, [ADR 0038](adr/0038-every-level.md)).

## BooksUnsynced

More than 1% of books have had no fresh snapshot since their connection closed. Polymarket
sends a snapshot when a token is subscribed; missing ones mean subscriptions failed (for
example too many tokens on one connection).

- `docker compose logs capture | grep -i subscribe`; restart capture to resubscribe everything.

## DeadLetters

Messages were set aside in `pm.dlq.v1`: frames the normalizer couldn't read (`NormalizerDeadLetters`),
or rows ClickHouse rejected (`SinkDeadLetters`). Usually a change in Polymarket's message format
(schema drift).

- Read a few: `rpk topic consume pm.dlq.v1 -n 5` (inside the redpanda container, with the
  SASL options from `.env`). The headers say where each came from.
- Fix the parser or the schema, then replay the raw topic for the affected span.

## CheckpointStale

The normalizer hasn't saved a checkpoint for 3 intervals (normally every 5 minutes), so a
restart would replay more of the raw buffer than it should.

- `docker compose logs normalizer | grep -i checkpoint`: a full disk or a permissions
  problem on the `normalizer-state` volume are the usual causes.

## SinkInsertsFailing

The sink's inserts have failed for a minute; it keeps retrying with backoff, and nothing
is committed until rows are stored, so nothing is lost.

- `docker compose logs --tail 50 sink`: the ClickHouse error. Connection refused means
  ClickHouse is down (see TargetDown); "too many parts" see ClickHouseTooManyParts.

## SinkStalled

Nothing was stored for 10 minutes while the normalizer publishes.

- `docker compose logs --tail 100 sink`; `docker compose restart sink`.

## SinkBehind

The sink has more than 2 million derived rows still to store (about 6 minutes at the
measured rate). Derived topics are kept 12 hours.

- ClickHouse slow (inserts, merges, memory)? The sink's insert time in Grafana.

## ClickHouseTooManyParts

A partition has more than 300 active parts (`ClickHouseTooManyParts`, a warning), or ClickHouse refused
inserts because of them (`ClickHouseInsertsRejected`, critical). Merges aren't keeping up: too many small
inserts, or the host is short of CPU or disk.

- `SELECT table, partition, count() FROM system.parts WHERE active GROUP BY table, partition ORDER BY 3 DESC LIMIT 5`.
- Bigger sink batches, or less load on the host, let merges catch up.

## HourlyViewsFailing

ClickHouse refreshes two views of its own every hour, and one of them, or both, has been
failing for more than three:

- `pm.keep_books_before_end` copies each market's book from 7, 6 and 3 days and 24 hours before
  its scheduled end into `pm.books_before_end`. Nothing is lost yet: the books stay in
  `pm.books_15m` for 14 days, and the next run copies all it missed.
- `pm.count_coverage` counts how complete today and yesterday are, into `pm.coverage_daily`. A
  day that wasn't counted by the end of the next one stays missing there.

To see which, and why:

- `SELECT view, status, exception, last_success_time, next_refresh_time FROM
  system.view_refreshes`.
- Run it now: `SYSTEM REFRESH VIEW pm.count_coverage`, then `SYSTEM WAIT VIEW
  pm.count_coverage`, which reports the error if it fails.

## DiskSpace

The host's disk is more than 70% full (warning) or 85% (critical), or Redpanda reports
its disk low (`RedpandaDiskSpace`). Retention is set to fit 200 GB (ADR 0020): ClickHouse TTLs (top of book 21
days, depth 30, 15-minute books 14), the raw topic 6 hours or 40 GiB, derived topics 12
hours. The tables kept for good (hourly liquidity, trades, books before markets end) grow
slowly.

- `docker system df`, `du -sh /var/lib/docker/volumes/*`.
- Shorten a TTL (`ALTER TABLE ... MODIFY TTL`) or the raw topic's retention.

## BackupStale

Backups are set up, and none has been completed for 26 hours. The data is still on the
server, but only there: if its disk dies now, everything since the last backup dies with it.

- `docker compose logs --tail 60 backup`. A failed attempt says why. The next one comes half an
  hour later, then after an hour, two, and every four.
- **"tables that only grow have fewer rows than before":** this server has less than the newest
  backup. It's new, or it lost a table. Restore first ([below](#restoring-a-backup)); the next
  backup then goes through.
- **"doesn't restore to what was backed up":** a new backup came back different, so it was
  deleted and the older ones kept. If it happens twice, look at ClickHouse's log and at the disk.
- **`AccessDenied`, `InvalidAccessKeyId` or `SignatureDoesNotMatch`:** the key was deleted, or can't
  write to the bucket. Make a new one and run `infra/vm/backups.sh`
  ([infra/README.md](../infra/README.md#backups)).
- **A cap was exceeded:** Backblaze's first 10 GB are free, and without a card on file it takes no
  more. This account has had a card since 2026-12-29, and a cap of $1 a day, far more than the backups
  need. So look under Caps & Alerts whether the cap is still there, and whether the card was refused.
  The dashboard's Backups row shows how much there is.
- **`NOT_ENOUGH_SPACE`:** ClickHouse writes each backup to its own disk first, so it needs room for
  one more full copy of the kept tables, and for a moment another to compare it with.
- Take one now, and see what it says: `docker compose exec backup python -m pmrt.backup now`.

## Restoring a backup

For a lost table, a lost disk or a new server. On a new server, run `infra/vm/setup.sh` first,
then `infra/vm/backups.sh` with the same bucket. Capture can go on meanwhile: rows that are
there already stay, and the tables keep one of each.

```bash
docker compose exec backup python -m pmrt.backup restore
```

It downloads the newest backup, unless it's still on the disk, restores it into a scratch
database, compares every table's rows and values with what was backed up, and only then adds
them to the real tables. What was captured after the backup, and the tables that aren't backed
up (top of book, per-minute depth, 15-minute books), are gone with the disk.

Then run `infra/vm/missing-results.sh`: capture asks what the markets paid that closed since that
backup.

Backblaze hands out as much a day as the download cap under Caps & Alerts allows. Since 2026-12-29
that's $1, about 100 GB. Without a card it's 1 GB: if the week's full backup and the newest daily one
are more than that together, the download is refused halfway with `AccessDenied`. So on a new account,
add a card and raise that cap before restoring.

To see that it works before you need it, run the **Server** workflow's `restore-drill`: it does the
same into an empty, throwaway ClickHouse next to the real one, and prints each table's rows.

## StoreDiffers

Every day at 08:20 UTC, 35 minutes of what capture received are replayed and compared with ClickHouse
([ADR 0037](adr/0037-the-daily-check.md)). The last check found a table with rows missing, or with more
than there should be.

- Actions → **Server** → `verify` prints what the last checks found, per table.
- Check a window next to it: `verify` with a start, such as `2027-01-08T04:55Z`, within the last 6 hours.
  If that one is fine, it was something that happened then: `measure` over that time says what.
- **Rows missing:** did the server restart around then? The sink should have gone back 15 minutes
  ([ADR 0036](adr/0036-after-a-power-cut.md)). The derived topics keep 12 hours, so within those the rows
  can still be loaded again: `docker compose stop sink`, set the group back with
  `rpk group seek pmrt-sink --to <unix time in milliseconds>` in the broker's container, and start it.
- **Too many rows:** two versions of the code derived different rows from the same records, as when a
  normalizer started again with a newer one in the middle of the window.
- It rings until a check finds no difference.

## StoreUnchecked

No such check has finished for 26 hours, so nobody knows. `docker compose logs verifier` says why it couldn't:
it needs a checkpoint of each normalizer from before the window, and the raw topic from there on.

- After a new server or a lost disk, the checkpoints are there an hour later.
- It tries again every 15 minutes, each time with the newest window there is.

## Watchdog

Always firing on purpose: it proves rules are evaluated and alerts can reach a receiver.
Every minute it leaves as a heartbeat to a check at healthchecks.io, whose silence is the
alert (next section).

## The server went quiet

Your phone says "... is DOWN", from healthchecks.io: it has heard nothing from the server
for 7 minutes. Something on the way from Prometheus to the internet has stopped, and
usually that's the whole server. Nothing is captured while it's down.

- Around 8:30 in the morning in Texas, it's likely a restart for an update that didn't end well
  ([ADR 0023](adr/0023-own-account.md)): the control panel, below, shows how far it got.
- Actions → **Server** → `status`. If the server answers, look for a container that isn't
  up (Prometheus, Alertmanager and the alert log carry the heartbeat); `deploy` starts them.
- If it doesn't answer, open the VPS in Contabo's control panel: is it running? Start it, or
  restart it there. Docker starts every service again at boot, capture reconnects from its
  saved market list, and the normalizer resumes from its checkpoint. If Power Off there does nothing, tick
  its box for a forced shutdown: that's a power cut, and the platform copes with one.
- After a power cut there's nothing to repair by hand. ClickHouse may have lost the last half minute, and
  the sink reads the last 15 minutes before it stopped again: `docker compose logs sink | grep restarted`
  says from when ([ADR 0036](adr/0036-after-a-power-cut.md)).
- The server runs but can't reach the internet: Contabo's status page, then their support.
- Only healthchecks.io is unreachable: `AlertsNotDelivered` fires too, and data is fine.

"... is UP" follows within about 2 minutes of the services starting. The time in between
is in `pm.gaps`, one row per connection.

To test it, run the **Server** workflow's `drill`: it stops everything until the phone has
been told, starts it again, and prints how long each took. It costs about 8 minutes of
data, so don't run it during an evening you want to measure.

## AlertsNotDelivered

Alertmanager can't deliver notifications to a receiver: alerts may be going unseen.

- `docker compose --profile monitoring logs --tail 50 alertmanager alertlog`.
- "couldn't reach the heartbeat check" in the alert log's log: healthchecks.io is down, or the
  check was deleted. Set a new URL with `infra/vm/alerts.sh HEARTBEAT_URL`.
- Phone notifications stopped but this didn't fire: the alert log still received them, so
  look for "couldn't send" lines in its log (ntfy down, or its rate limit), and check
  `NTFY_TOPIC` in `.env`.

## RulesFailing

Prometheus failed to evaluate some rules (a bad expression, or a query too heavy).

- Prometheus's Rules page (127.0.0.1:9090/rules) shows the error for each rule.
