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
- **First measurement on the host** (2026-12-22, 15:08 UTC, ~10 minutes after start, at
  7,409 frames a second): capture and the normalizer each used about one full core, and
  the normalizer ran 12.9 s behind the newest record (p99 receive to processed 29.5 s),
  where the runners stayed near a second at twice the rate. The host's CPU counters add up
  to ~3.9 of its 6 cores, with steal reported as 0, so part of each second never reaches
  the VM. One process per core is the limit, and the feed's evening peaks are about twice
  this rate: the fix is ADR 0007's scale-out path, lanes, or a faster host.
