# 0016. A small paid VPS, after Oracle's free tier stayed full

- **Status:** accepted; supersedes [0002](0002-hosting.md)
- **Date:** 2026-12-22

## Context
ADR 0002 chose Oracle Cloud's Always Free Arm VM. It never came: every launch since
2026-12-18 20:31 UTC got "Out of host capacity", in all three availability domains of
the home region. First a Cloud Shell loop asked, then a GitHub Actions workflow made
1,510 launches from 12-20 to 12-22, every one out of capacity but one, which Oracle
rate-limited ([counted](../../measurements/2026-12-22-oracle-launches.json); for example
[50967393233](../../measurements/runs/50967393233.md): 168 launches, 168 out of capacity). Oracle
gives no date.

Meanwhile the platform needs to run around the clock: the thin-books question
(README, "How I built this") needs about a month of order books.

## Decision
A Contabo Cloud VPS 6 in US Central: 6 shared vCPUs, 12 GB of memory, a 200 GB SSD,
Ubuntu 24.04 on x86, month to month, $11.95 a month ($9.95, plus $2 for the US
location). It's the size the design was planned for (0002's 12 GB and 200 GB), so the
retention in ADR 0003 holds. Same `compose.yaml`. Root logs in with SSH keys only, the
firewall lets in SSH only, and every service port stays bound to 127.0.0.1
(`infra/vm/setup.sh`). The Oracle retry workflow is removed.

## Alternatives
- **Keep waiting on Oracle:** free, but four days and 1,510 tries in, nothing.
- **Oracle Pay As You Go:** still free within the Always Free limits, after a card
  authorization; reports of it getting A1 capacity sooner are mixed.
- **Hetzner CX33 or CAX21** (8 GB, about €8.50 a month): reported unavailable to order
  in every check from September to late October 2026; the plans that could be ordered
  cost 3–4 times as much.
- **OVHcloud VPS-3** (12 GB, $12.32 a month): half the disk.
- **Contabo in the EU** ($9.95, no location fee): every measurement so far came from
  US runners, and keeping the host in the same country keeps them comparable.

## Consequences
- $11.95 a month, owner-approved; cancel any month.
- x86, like CI, so no Arm surprises; 6 vCPUs instead of the runners' 2 gives the
  normalizer room at the feed's peaks (ADR 0008). Contabo's vCPUs are shared and its
  disks are SSDs, not NVMe, so throughput and lag are measured on the host, not assumed.
- Retention (ADR 0003) was sized for 200 GB; the DiskSpace alerts (70% and 85%) say
  if the host's real rates differ.
- **The first two hours on the host** (2026-12-22, one lane, 6,848 frames a second,
  [51627350773](../../measurements/runs/51627350773.md),
  [saved](../../measurements/2026-12-22-host-lanes.json)): capture and the normalizer each used
  about one full core, and 15% of the records took the normalizer more than 5 s. On a runner, 99%
  were stored within 1.4 s at twice the rate
  ([50430117746](../../measurements/runs/50430117746.md)).
  The host's CPU counters add up to 4.5 of its 6 cores, so part of each second never reaches the VM.
  One process per core is the limit, and the feed's evening peaks are about twice this rate: the fix
  is ADR 0007's scale-out path, lanes, or a faster host.
- **The CPU it gets has a rhythm** (first night, 12 hours,
  [51415685676](../../measurements/runs/51415685676.md),
  [saved](../../measurements/2026-12-23-host-night.json)). In the usual minute the server is given
  4.3 cores' worth of time. For half a minute after every fifth minute on the clock it's less, while
  the feed and the server's own use stay flat:

  | Seconds after a fifth minute | 0–15 | 15–30 | Any other 15 seconds |
  | --- | --- | --- | --- |
  | CPU time given, cores | 3.91 | 3.28 | 4.25 |
  | CPU time used, cores | 2.30 | 2.47 | 2.52 |
  | Lane 0's normalizer behind, p99 | 4.59 s | 4.69 s | 0.95 s |

  Scheduled jobs like to start then, so other customers on the same machine are the likely reason.
  Contabo doesn't say. Nothing is lost: what comes in waits in the broker, and the normalizers catch
  up within the minute. The broker and the disk aren't part of it: the broker answered 99% of its
  requests within 18 ms. The normalizers now keep their extra work out of that half minute
  ([ADR 0028](0028-after-the-slow-half-minute.md)).
- **On a busy evening it's less still, and connections fall behind** (second evening, four hours,
  [51505531341](../../measurements/runs/51505531341.md),
  [saved](../../measurements/2026-12-23-host-evening.json)). The server was given 3.7 cores' worth on
  average, where it had been 4.4 [the evening before](../../measurements/2026-12-22-host-evening.json)
  with the same load. At 02:22 UTC it was 1.6, and the platform needs about 2.2: lane 0 was 10 to 30
  seconds behind at that moment.

  In the same four hours 70 connections didn't answer a `PING` for 30 seconds, so capture opened them
  again. They weren't dead: data kept coming until capture hung up, and the gaps they left are just
  the 2.6 seconds it took to reconnect ([51707641155](../../measurements/runs/51707641155.md)).
  But it was late, by about 45 seconds
  ([51803638592](../../measurements/runs/51803638592.md)),
  and the answers waited in line behind it. For 28 minutes of that evening SourceLagging fired: over
  1% of the updates came more than 30 seconds after Polymarket's own time on them. On GitHub's
  runners none of 2.2 million updates came even 10 seconds late
  ([51642730278](../../measurements/runs/51642730278.md)),
  and 20 chaos tests had no such connection, for example
  [51438828232](../../measurements/runs/51438828232.md).
  The last night on that machine showed why, once capture counted packets too
  ([ADR 0022](0022-completeness.md)): 2.9% of them came after a hole, and up to 15% in a minute
  ([51811402518](../../measurements/runs/51811402518.md)). The packet that belongs in the hole got
  lost or came late, and a connection hands nothing over until the hole is filled. On GitHub's
  runners it was 0.02% ([51710143353](../../measurements/runs/51710143353.md)).

  Neither faster code nor more lanes help when there's less CPU time than the work needs, or when
  packets get lost. A less busy machine would, so Contabo was asked for one the same day.
- **Contabo moved the server to another machine** on 2026-12-25, while it ran: same address, same data,
  nothing to set up again. The move cut 45 of the 68 connections once, for 47 to 50 seconds
  ([51803638592](../../measurements/runs/51803638592.md)). The new machine is quieter at night. Its
  evenings differ (times in UTC; midnight is 6 PM in Texas):

  | | Machine | Frames a second | CPU time given, cores: average, worst minute | Packets after a hole | Updates over 1 s and over 10 s late | Normalizers behind, p99 |
  | --- | --- | --- | --- | --- | --- | --- |
  | Night, 12-25, 06:00–13:00 ([51811402518](../../measurements/runs/51811402518.md)) | old | 6,832 | 4.2, 3.0 | 2.9% | 5.6%, 0.32% | 1.9 and 1.6 s |
  | The same hours, 12-26 ([51979723813](../../measurements/runs/51979723813.md)) | new | 6,379 | 4.8, 3.2 | 1.2% | 0.9%, 0.01% | 0.7 and 0.7 s |
  | Wednesday evening, 12-23, 23:50–03:50 ([51505531341](../../measurements/runs/51505531341.md)) | old | 9,846, a fifth of which no longer comes ([ADR 0029](0029-results-from-the-listing.md)) | 3.7, 2.4 | not counted yet | not counted yet | 4.2 and 3.8 s |
  | Friday evening, 12-26, 00:00–05:00 ([51979525537](../../measurements/runs/51979525537.md)) | new | 7,214 | 3.8, 2.6 | 5.0% | 8.2%, 0.79% | 1.3 and 1.3 s |
  | Saturday evening, 12-27, 00:00–05:00 ([52180230515](../../measurements/runs/52180230515.md)) | new | 7,741 | 3.4, 2.2 | 7.5% | 20%, 4.3% | 1.6 and 1.8 s |
  | Football Sunday, 12-27, 18:00–05:00 ([52312924700](../../measurements/runs/52312924700.md)) | new | 8,497 | 4.3, 2.9 | 1.7% | 5.2%, 0.05% | 0.9 and 0.9 s |

  Two things stand out. The normalizers keep up on every evening now, because the code needs less:
  the rows of a minute are no longer written all at once
  ([ADR 0028](0028-after-the-slow-half-minute.md)), and a fifth of the messages is no longer sent.
  And how late the updates come has little to do with the load. The busiest day was the best one,
  because the provider gave more CPU time.
- **The day the provider patched its machines,** 2026-12-29, was the worst so far
  ([52607719385](../../measurements/runs/52607719385.md)). Until 08:00 UTC the server had 4.3 to 5.3 cores. From 12:00
  on it had 2.5 to 3.2, up to 16% of the packets came after a hole, and more than half of the updates over a
  second late. In the worst five minutes it took 14 s until 99% of what came in had its rows in the broker, and in a
  day 610 connections had fallen so far behind that capture opened them again
  ([52606489133](../../measurements/runs/52606489133.md)). That day Contabo stopped and started every server
  it has, for a hole in the software that runs them (CVE-2026-137688), which is probably why. This one
  started again at 22:19 UTC, without a shutdown before it
  ([52766530425](../../measurements/runs/52766530425.md)), and all services came back by themselves. No
  connection was away for longer than 121 s ([52769029788](../../measurements/runs/52769029788.md)). Since
  then the server has 4.1 to 5.4 cores again, in the busy evening hours as well
  ([52769449905](../../measurements/runs/52769449905.md)).
- **What's left is the provider's.** [ADR 0031](0031-a-cpu-for-the-card.md) looked for the lost
  packets step by step. The ones this server dropped itself are over. The rest go missing before it
  takes them in, and how many follows the CPU time the provider gives. Nothing is lost for good, since
  TCP sends them again, but on an evening like that Saturday a fifth of the updates come over a second
  late. The question this data is for doesn't mind: it compares prices a week before a match. If one
  ever does, it takes a server with CPUs of its own.
