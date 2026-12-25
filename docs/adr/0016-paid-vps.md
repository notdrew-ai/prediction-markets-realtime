# 0016. A small paid VPS, after Oracle's free tier stayed full

- **Status:** accepted; supersedes [0002](0002-hosting.md)
- **Date:** 2026-12-22

## Context
ADR 0002 chose Oracle Cloud's Always Free Arm VM. It never came: every launch since
2026-12-18 20:31 UTC got "Out of host capacity", in all three availability domains of
the home region. First a Cloud Shell loop asked, then a GitHub Actions workflow made
1,510 launches from 12-20 to 12-22, every one out of capacity but one, which Oracle
rate-limited (for example [50967393233](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/50967393233):
168 launches, 168 out of capacity). Oracle gives no date.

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
  [51627350773](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51627350773),
  [saved](../../measurements/2026-12-22-host-lanes.json)): capture and the normalizer each used
  about one full core, and 15% of the records took the normalizer more than 5 s. On a runner, 99%
  were stored within 1.4 s at twice the rate
  ([50430117746](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/50430117746)).
  The host's CPU counters add up to 4.5 of its 6 cores, with steal reported as 0, so part of each
  second never reaches the VM. One process per core is the limit, and the feed's evening peaks are about twice
  this rate: the fix is ADR 0007's scale-out path, lanes, or a faster host.
- **The CPU it gets has a rhythm** (first night, 12 hours,
  [51415685676](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51415685676),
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
  [51505531341](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51505531341),
  [saved](../../measurements/2026-12-23-host-evening.json)). The server was given 3.7 cores' worth on
  average, where it had been 4.4 the evening before with the same load. At 02:22 UTC it was 1.6, and the
  platform needs about 2.2: lane 0 was 10 to 30 seconds behind at that moment.

  In the same four hours 70 connections didn't answer a `PING` for 30 seconds, so capture opened them
  again. They weren't dead: data kept coming until capture hung up, and the gaps they left are just
  the 2.6 seconds it took to reconnect ([51707641155](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51707641155)).
  But it was late. For 28 minutes of that evening SourceLagging fired: over 1% of the updates came
  more than 30 seconds after Polymarket's own time on them. Most likely the answers waited in line
  behind those. On GitHub's runners none of 2.2 million updates came even 10 seconds late
  ([51642730278](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51642730278)),
  and 20 chaos tests had no such connection. Whether it's packets that get lost on the way to this
  server isn't measured yet. Capture counts them now ([ADR 0022](0022-completeness.md)).

  Neither faster code nor more lanes help when there's less CPU time than the work needs. A less busy
  machine would, so Contabo was asked for one the same day.
