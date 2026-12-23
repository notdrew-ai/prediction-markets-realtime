# 0017. Lanes: the markets split so each stage uses more than one core

- **Status:** accepted
- **Date:** 2026-12-22

## Context
Capture and the normalizer each run in one Python process, so each can use one core at
most. On the VPS (ADR 0016) that was the limit within minutes: at 7,409 frames a second,
both used a whole core and the normalizer ran 12.9 s behind the newest record (p99 receive
to processed 29.5 s). The feed averaged 11,040 messages a second on a Friday and peaks near
18,000 (ADR 0008). The host had cores to spare: its counters showed ~1.6 cores idle.

ADR 0007 named the way out: lanes, "a partition per group of markets, chosen by capture,
so a market never changes partition".

## Decision
- **A lane is the whole pipeline for a slice of the markets:** its own capture, its own
  raw topic and its own normalizer. All of them write the same derived topics, and the
  one sink stores them.
- **A market's lane is `crc32(market id) mod LANES`.** It never changes while the lane
  count stays the same. Each capture lists the markets and keeps only its lane's.
- **Inside a lane, ADR 0007 holds unchanged:** one raw topic with one partition
  (`pm.raw.v1.lane0`, `pm.raw.v1.lane1`, ...), read in the order that lane's capture
  received every frame. Every reader still refuses more than one partition.
- **Each lane's pieces have names of their own:** consumer group `pmrt-normalizer-laneN`,
  checkpoint file, saved listing, and connection names `lNc000`, ... Connection names are
  part of a session gap's row id, so two lanes must not share them.
- **With one lane, the default, nothing changes:** `pm.raw.v1`, `pmrt-normalizer`,
  `c000`.
- **Compose:** lane 0 is the `capture` and `normalizer` services. Lane 1 is
  `capture-lane1` and `normalizer-lane1`, in the profile `lanes`. `LANES` in `.env`
  picks one or two lanes; the setup and deploy scripts turn the profile on to match.
- **Prometheus:** `lanes/<LANES>/` holds one file of targets per lane count, and every
  target carries a `lane` label.
  - CaptureNotStreaming and NormalizerStalled now judge each lane on its own, so a healthy
    lane can't hide a silent one.
  - The overview shows CPU per lane.
- **Checks:**
  - `verify_raw` runs once per lane.
  - `verify_store` replays every lane's raw topic, each through a processor of its own, as
    each lane's normalizer did.
  - The smoke test runs twice on every pull request: with one lane and with two.

## Alternatives
- **One normalizer reading several partitions:** still one process, so still one core.
  It also reorders a token's updates across a capture restart; ADR 0007's first chaos run
  failed that way.
- **One raw topic with a partition per lane:** the same idea. Separate topics leave every
  reader's one-partition rule as it was, and keep the lanes independent of each other.
- **Threads inside one process:** Python's global interpreter lock lets only one thread
  run Python code at a time.
- **Several processes inside one container:** this hides the lanes from monitoring and
  from Docker's restarts.
- **A faster host:** Contabo's Performance line costs about twice as much. It stays the
  fallback (ADR 0016).
- **Fewer markets:** the $10,000+ markets are 45% of updates. Dropping the rest would
  drop the thin markets that the thin-books question is about.

## Measured on the host
Two lanes, deployed 2026-12-22, about 5 minutes after the start (17:29 UTC, from the
host's Prometheus), against one lane that morning (ADR 0016) at a similar load:

| | One lane (15:08 UTC) | Two lanes (17:29 UTC) |
| --- | --- | --- |
| Frames a second | 7,409 | 7,226 (3,489 and 3,737) |
| Capture's CPU, per process | ~1 core | 0.67 and 0.69 cores |
| Normalizer's CPU, per process | ~1 core | 0.46 and 0.49 cores |
| Normalizer behind the newest record | 12.9 s | 0.13 s and 0.20 s |
| p99 receive to processed | 29.5 s | 1.75 s and 1.69 s (window still holds the start) |
| p99 receive to broker | 2.44 s | 0.29 s and 0.35 s |
| Host CPU in use (all modes but idle) | 2.3 cores | 2.8 cores |

Splitting cost CPU: capture used ~190 µs a frame per lane, against ~135 µs when one
process did all of it, and the host's busy time rose by about half a core. Each process
now has room, but not twice the room: at about 5,000 frames a second per lane, capture
would fill a core again, so the feed's peaks can still push it to its limit.

**The first evening** (Tuesday 2026-12-22,
[both windows](../../measurements/2026-12-22-host-evening.json)) reached 13,019 frames a second
in its busiest minute. No frame waited in capture's buffer, none was dropped, no update was
missed, and the normalizers' p99 delay stayed under 5 s. In the last two hours, with less work per
frame in capture ([ADR 0021](0021-reading-in-rounds.md)) and the normalizer
([ADR 0008](0008-processing-in-python.md)), 9,832 frames a second took 0.54 and 0.50 cores in
capture, 0.60 and 0.58 in the normalizers, and 2.6 of the 4.35 cores the host was given.

That isn't the most the feed does. On the evening of Friday 2026-12-18 (00:55 to 03:12 UTC), eight
live tests took in 14,000 to 16,400 records a second
([the least](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/50430117746),
[the most](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/50433597593)). (The
first five-hour measurement averaged 16,790, but it got every update twice:
[ADR 0001](0001-source-universe-and-sharding.md).) But CPU grows much more slowly than the load. In
the usual minute of the night and morning after
([51373874049](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51373874049),
[saved](../../measurements/2026-12-23-host-night.json)):

| Frames a second, lane 0 | Capture | Normalizer | Its p99 delay |
| --- | --- | --- | --- |
| 3,000 to 4,000 | 0.50 cores | 0.50 cores | 0.9 s |
| 4,000 to 5,000 | 0.52 | 0.58 | 1.0 s |
| 5,000 to 6,000 | 0.56 | 0.64 | 1.4 s |

A straight line through these minutes puts an evening like that Friday at 0.7 to 0.8 of a core
for each normalizer, 0.6 for each capture, and 3 of the 4.35 cores the host is given. That's a
forecast from half the load: such an evening still has to be measured.

## Consequences
- Each lane lists the Gamma API itself: with two lanes, two listings every 5 minutes.
- The raw topic's size cap (40 GiB) is split evenly across the lanes.
- Lanes remove the one-core ceiling, not the CPU cost. At the evening peaks, the host's
  total CPU can still be the limit.
- Changing the lane count moves about half the markets to another lane. Their books
  rebuild from fresh snapshots, so change it rarely, and stop the lane-1 services by hand
  when going back to one lane.
- The chaos test runs two lanes, like the server. It breaks one lane at a time, and the other
  must keep going; then every lane at once. Each lane's raw topic, the tables across both,
  and each lane's alerts, firing and resolved on the phone, must come out right. It found two
  alerts that mixed the lanes up: one lane's capture being down held back the other lane's
  alerts, and made its own normalizer look behind.
