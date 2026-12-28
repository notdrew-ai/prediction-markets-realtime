# 0002. One Oracle Cloud Always Free Arm VM

- **Status:** superseded by [0016](0016-paid-vps.md): Oracle never had capacity
- **Date:** 2026-12-18

## Context
The platform has to run around the clock for $0. It needs ~2 cores, several GB of memory
for Redpanda and ClickHouse, and room for ~110 GB of derived data plus a raw buffer.

## Decision
Oracle Cloud's Always Free Ampere A1 VM (2 OCPUs, 12 GB, 200 GB boot volume, Ubuntu
24.04), running everything from the repo's `compose.yaml`. `infra/oci/` creates the
network and the VM from Cloud Shell; SSH keys only; every service port bound to
127.0.0.1, dashboards through an SSH tunnel.

## Alternatives
- **Google's free e2-micro:** 1 GB of memory.
- **AWS's free plan:** ends after 6 months.
- **A home PC:** gaps whenever it sleeps, and ~17 TB a month of downloads.
- **A paid VPS, or Oracle Pay As You Go** (still free within the Always Free limits, but it
  needs a card authorization): only with the owner's OK.

## Consequences
- 2 cores are tight: on 2-vCPU GitHub runners the whole pipeline kept up with 14,000 raw records
  a second ([50430117746](../../measurements/runs/50430117746.md)) and not with 16,000 ([50431656440](../../measurements/runs/50431656440.md)), and the feed's busiest
  second so far had 17,968 ([50386014868](../../measurements/runs/50386014868.md)).
- Until the VM exists, the platform runs on GitHub-hosted runners for tests only.
