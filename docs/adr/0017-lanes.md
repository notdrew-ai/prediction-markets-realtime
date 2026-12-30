# 0017. Lanes: the markets split so each stage uses more than one core

- **Status:** accepted
- **Date:** 2026-12-22

## Context
Capture and the normalizer each run in one Python process, so each can use one core at
most. On the VPS (ADR 0016) that was the limit from the start: at 6,848 frames a second, both
used a whole core, and 15% of the records took the normalizer more than 5 s. The feed had averaged
11,040 messages a second on a Friday, with 17,968 in its busiest second (ADR 0008). The host had
cores to spare: of the 4.5 it was given, 2 were idle.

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
- **Fewer markets:** the $10,000+ markets are 45% of updates
  ([measured](../../measurements/2026-12-18-by-market-30min.json)). Dropping the rest would drop
  the thin markets that the thin-books question is about.

## Measured on the host
The server's first two hours with one lane, and its first two with two, on 2026-12-22
([both saved](../../measurements/2026-12-22-host-lanes.json)):

| | One lane | Two lanes |
| --- | --- | --- |
| When, UTC | 15:00 to 17:00 ([51627350773](../../measurements/runs/51627350773.md)) | 17:30 to 19:30 ([51627377884](../../measurements/runs/51627377884.md)) |
| Frames a second | 6,848 | 7,638 (3,872 and 3,766) |
| Capture's CPU, per process | 0.97 cores | 0.71 and 0.71 |
| Normalizer's CPU, per process | 0.96 cores | 0.56 and 0.59 |
| Records that took the normalizer more than 5 s | 15% | 0.5% and 0.5% |
| Its p99 delay | between 10 and 30 s | between 2 and 5 s, both |
| p99 receive to broker | 1.7 s | 0.9 and 0.8 s |
| Host CPU in use (all modes but idle) | 2.5 cores | 2.7 cores |

Splitting cost CPU: capture used about 185 µs a frame per lane, against 142 when one process did
all of it. Each process now has room, but not twice the room: at about 5,400 frames a second per
lane, capture would fill a core again, so the feed's peaks can still push it to its limit.

**The first evening** (Tuesday 2026-12-22,
[both windows](../../measurements/2026-12-22-host-evening.json)) reached 13,019 frames a second
in its busiest minute. No frame waited in capture's buffer, none was dropped, no update was
missed, and the normalizers' p99 delay stayed under 5 s. In the last two hours, with less work per
frame in capture ([ADR 0021](0021-reading-in-rounds.md)) and the normalizer
([ADR 0008](0008-processing-in-python.md)), 9,832 frames a second took 0.54 and 0.50 cores in
capture, 0.60 and 0.58 in the normalizers, and 2.6 of the 4.35 cores the host was given.

That isn't the most the feed does. On the evening of Friday 2026-12-18 (00:55 to 03:12 UTC), eight
live tests took in 14,000 to 16,400 records a second
([the least](../../measurements/runs/50430117746.md),
[the most](../../measurements/runs/50433597593.md)). (The
first five-hour measurement averaged 16,790, but it got every update twice:
[ADR 0001](0001-source-universe-and-sharding.md).) But CPU grows much more slowly than the load. In
the usual minute of the night and morning after
([51373874049](../../measurements/runs/51373874049.md),
[saved](../../measurements/2026-12-23-host-night.json)):

| Frames a second, lane 0 | Capture | Normalizer | Its p99 delay |
| --- | --- | --- | --- |
| 3,000 to 4,000 | 0.50 cores | 0.50 cores | 0.9 s |
| 4,000 to 5,000 | 0.52 | 0.58 | 1.0 s |
| 5,000 to 6,000 | 0.56 | 0.64 | 1.4 s |

A straight line through these minutes puts an evening like that Friday at 0.7 to 0.8 of a core
for each normalizer, 0.6 for each capture, and 3 of the 4.35 cores the host is given.

**The Christmas weekend** was the first real test, three busy days in a row
([all 53 hours](../../measurements/runs/52313964864.md)):

| | Frames a second: average, busiest minute | Capture, per lane | Normalizer, per lane | Until a frame is processed, p99 per lane | Until all its rows are in the broker, p99 per lane | The same in the worst 5 minutes |
| --- | --- | --- | --- | --- | --- | --- |
| Friday evening ([51979525537](../../measurements/runs/51979525537.md)) | 7,214, 10,020 | 0.41, 0.41 cores | 0.48, 0.49 cores | 1.3, 1.3 s | 3.4, 3.5 s | 6.1 s |
| Saturday evening ([52180230515](../../measurements/runs/52180230515.md)) | 7,741, 10,548 | 0.43, 0.43 | 0.52, 0.54 | 1.6, 1.8 s | 3.8, 3.9 s | 7.1 s |
| Football Sunday, 11 hours ([52312924700](../../measurements/runs/52312924700.md)) | 8,497, 11,636 | 0.40, 0.41 | 0.42, 0.45 | 0.9, 0.9 s | 2.8, 2.9 s | 4.7 s |

In none of them did a frame wait in capture's buffer, get dropped, or go missing from a book's
sequence. But on Saturday evening 99 connections were cut because they had fallen more than 30 seconds
behind, and 8% of the updates came more than 5 seconds late. `SourceLagging` didn't ring: it waits until
1% are over 30 seconds late for 10 minutes in a row. The busiest minute of the weekend was on Saturday
morning: 12,169 frames a second. A fifth of the messages no longer comes since 12-25
([ADR 0029](0029-results-from-the-listing.md)), so on that Friday it would have counted as about 15,200.
In the quarter of an hour around it, 11,317 a second took 0.37 cores in each capture, 67 and 65 µs a
frame, where it was 185 when the lanes were new. In its busiest minute a normalizer used 0.70 of a core,
and a capture 0.54, so two lanes held these days with room to spare.

*Corrected on 2026-12-30:* this said that no alert fired, without the 99 connections, that a process uses "about
half a core at most", and that two lanes hold the feed's peaks. That evening in December, counted without
the fifth that's gone, had 11,200 to 13,100 frames a second for two hours, which these days didn't reach. And the
table only had the time until a frame is processed, which hides a slow broker
([ADR 0026](0026-commit-when-delivered.md)).

## Consequences
- Each lane lists the Gamma API itself: with two lanes, two listings every 5 minutes.
- The raw topic's size cap (40 GiB) is split evenly across the lanes.
- Lanes remove the one-core ceiling, not the CPU cost. The whole server uses about 2 cores
  on a busy evening, and has been given 3.4 to 4.3 on average (ADR 0016).
- Changing the lane count moves about half the markets to another lane. Their books
  rebuild from fresh snapshots, so change it rarely, and stop the lane-1 services by hand
  when going back to one lane.
- The chaos test runs two lanes, like the server. It breaks one lane at a time, and the other
  must keep going; then every lane at once. Each lane's raw topic, the tables across both,
  and each lane's alerts, firing and resolved on the phone, must come out right. It found two
  alerts that mixed the lanes up: one lane's capture being down held back the other lane's
  alerts, and made its own normalizer look behind.
