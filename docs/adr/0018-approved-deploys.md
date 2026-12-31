# 0018. Deploys run from GitHub Actions, approved on a phone

- **Status:** accepted
- **Date:** 2026-12-22

## Context
Every deploy, and every look at the server, needed the one PC that holds the SSH key. A
fix waited until someone sat at that PC, and what the server measured reached this repo by
copy and paste instead of from a run anyone can open.

## Decision
The `Server` workflow asks the server for one of ten things: `status`, `deploy` (the latest
`main`), `rollback <commit>`, `drill` (stop everything until the phone says so, then start it
again: [ADR 0015](0015-phone-alerts.md)), `measure` (what the platform did over some hours:
load, CPU, lag, gaps), `profile` (where a service spends its time now, or where packets get
lost on the way in), `data` (what's stored, in counts), `analysis` (the answer, once it may be
known: [ADR 0035](0035-the-method.md)), `verify` (what the daily checks of the store found:
[ADR 0037](0037-the-daily-check.md)) or `restore-drill` (the newest backup into an empty
ClickHouse, compared: [ADR 0024](0024-backups.md)). The last six are why a number about the server
can link to a run.

- **Nothing happens without an approval.** The key is a secret of the `production`
  environment. GitHub hands it to a run only after the required reviewer approves that run,
  which works from a phone, and only to workflows on `main`.
- **The key can't do anything else, even if it leaks.** On the server it belongs to an
  account of its own with no password (`pmrt-actions`). sshd runs `infra/vm/remote.sh`
  whatever the client asks for, and gives it no terminal, tunnel or file copy. sudo lets the
  account run that script and nothing more, and the script matches the request exactly.
- **A rollback has to name a commit of `main`,** so the worst a leaked key could do is move
  the server between versions that were already merged. It can't go back past the scripts
  that let Actions ask for the next deploy.
- **The server's identity is pinned** in the same secret, so a run can't be tricked into
  talking to another machine.
- **The log is public,** so the script prints no address, no setting from `.env` and none of
  the services' own logs.
- **A dropped connection doesn't stop a deploy halfway:** it runs on in a session of its own.

`infra/vm/test-remote.sh` proves this on every change to these scripts, over a real sshd and
sudo: the requests it lists work, and a shell, a terminal, a tunnel, a file copy, a second
command after an allowed one and a commit that isn't on `main` are all refused.

## Alternatives
- **The root key as an Actions secret:** the least work, but a leak would be the whole server.
- **A self-hosted runner on the server:** GitHub warns against one on a public repository,
  where a pull request from a fork can run code on it.
- **The server pulls `main` on a timer:** no key at all, but no approval either, and a bad
  merge would deploy itself.

## Consequences
- Whoever can merge to `main` and approve a run can run code on the server, as an account
  with sudo ([ADR 0023](0023-own-account.md); as root before it). That's one person, as before.
- Each deploy now leaves a record: the commit, who approved it and what happened.
- SSH from the PC still works, for what this can't do.

## Undone once, for real
*Added on 2026-12-31.* On December 30 at 23:33 UTC the server got a new commit of `main`
([52862357840](../../measurements/runs/52862357840.md)). At 23:48 it went back to the one before
([52864609719](../../measurements/runs/52864609719.md)), stayed there for an hour, and got `main` again, with one more
pull request in it ([52873187281](../../measurements/runs/52873187281.md)). From my approval to a running platform the
rollback took a little over two minutes. Each of the three restarted every service and cost the usual connection
30 s, and the slowest one 52 ([52985895052](../../measurements/runs/52985895052.md)).

The check of the store ([ADR 0037](0037-the-daily-check.md)) went over all of it, from 23:25 to 01:10 UTC: 23.9
million rows in three runs, and no difference ([52868223284](../../measurements/runs/52868223284.md),
[52877713785](../../measurements/runs/52877713785.md), [52881364102](../../measurements/runs/52881364102.md)).
