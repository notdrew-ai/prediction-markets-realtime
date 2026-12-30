# 0040. A merge needs the live test, and the platform's goal has an alert

- **Status:** accepted
- **Date:** 2026-12-30

## Context
Three gaps between what I say I do and what stops me from not doing it:

- **Merges.** On 2026-12-25 I merged three pull requests (#54, #55 and #56) within 20 seconds. Each had passed
  its own checks, but the three together went to the server ten hours before they had a live test. `main` only
  asked for the unit and integration tests, and not that a branch is up to date.
- **The live test can miss changes.** It ran when certain files changed, and the list had holes: what lists the
  markets (`measure.py`) and the locked versions of every library (`uv.lock`) weren't on it.
- **The goal isn't watched.** Every row of what comes in is to be in the broker within 5 seconds, for 99 of 100
  messages. NormalizerBehind only rings at 2 minutes.

## Decision
- **`main` requires the check `live test`,** and that a branch is up to date with it. So what's merged is what was
  tested. The check always reports: it passes if the smoke test passed with one lane and with two, or if
  nothing in the pipeline changed. (GitHub waits forever for a required check that doesn't start, so a change to the
  docs couldn't be merged.)
- **The list of files is short and wide:** all of `src/`, `docker/` and `contracts/`, and what builds or runs them.
- **`NormalizerSlow`** rings when a lane misses the goal for 10 minutes. From December 23 to 29 it would have rung
  11 times ([52766979760](../../measurements/runs/52766979760.md), [52769029788](../../measurements/runs/52769029788.md)):
  four times on December 24, once while the provider moved the server on the 25th, once early on the 27th, and
  five times on the 29th, when the server got half of its CPU time ([ADR 0016](0016-paid-vps.md)). The longest took
  73 minutes.
- **Late updates and cut connections don't ring.** I can't do anything about them. They're counted for every day
  in `pm.lost_time` ([ADR 0039](0039-lost-time.md)).
- **Updates come once a month, in one pull request** (`.github/dependabot.yml`): the actions, the Python packages
  and the images. The live test covers them together. ClickHouse and Prometheus stay on their long-term-support
  lines, and Python on its version, until I decide otherwise.
- **The broker's image goes by its name on Docker Hub.** Dependabot's first run got "429 Too Many Requests" for it,
  and opened no pull request, for anything. `docker.redpanda.com`, the address that Redpanda gives, passes requests on
  to Docker Hub, which counts everybody who comes that way as one visitor. It turned down 72 of 72 lookups, and
  Docker Hub itself answered 72 of 72 ([52780723117](../../measurements/runs/52780723117.md)). It's the same image.

**In place since 2026-12-30.** `main` has both rules. The first pull request with updates (#72: Prometheus,
Alertmanager, Grafana, node-exporter, boto3 and an action) passed the live test
([52786606652](../../measurements/runs/52786606652.md)). Nothing in it is urgent, so it waits until the month of data for
the answer is in ([ADR 0035](0035-the-method.md)).

## Alternatives
- **A merge queue** tests the combination by itself. GitHub has it for organizations' repos, not for a personal one.
- **One pull request per package:** ten or more a month, for one person to read and merge one after the other.

## Consequences
- Every merge makes the other open pull requests out of date. They're updated and tested again before their turn,
  which takes about 25 minutes each.
- CI reads the versions of Prometheus and Alertmanager from `compose.yaml`, so it tests the rules with the ones
  that will run.
