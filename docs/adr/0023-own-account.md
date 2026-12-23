# 0023. The platform runs as an account of its own, and root can't log in

- **Status:** accepted
- **Date:** 2026-12-22

## Context
`setup.sh` ran everything as root: it owned the code and the passwords, root's SSH door was
open to the internet (to a key only), and an approved deploy from GitHub ran as root too
([ADR 0018](0018-approved-deploys.md)). None of that needs root. And nothing said whether
the server was installing its security updates.

## Decision
- **An account named `pmrt` owns `/opt/pmrt` and runs the stack.** It has your SSH key, sudo
  and Docker, and no password at all.
- **Root can't log in over SSH, and neither can any password.**
- **GitHub Actions' key runs `remote.sh` as `pmrt`,** not as root. sudo allows its account
  that one script, as that one user.
- **Security updates install themselves,** through Ubuntu's `unattended-upgrades`. The script
  turns them on where they aren't, and `status` shows the last run and whether an update is
  waiting for a reboot, so an approved run is the proof.
- **The change takes two logins on purpose.** `infra/vm/harden.sh` run as root makes the
  account and hands the platform over, without restarting it. Run again as `pmrt`, over SSH,
  it shuts root out: that it runs at all proves the new login, sudo and Docker work.

`infra/vm/test-remote.sh` makes the whole move on every change to these scripts, over a real
sshd: before it, root's key logs in; after it, that key opens `pmrt` only, the secret GitHub
already has still deploys and rolls back, and `undo` lets root in again.

## Alternatives
- **A sudo password:** typed for every deploy, or stored where the deploy can read it. The
  SSH key is the guard, and it never leaves the PC.
- **Rootless Docker:** the one that would really take root away from the services' engine.
  But it brings its own network stack, in user space, on a server whose CPU is the scarce
  part ([ADR 0017](0017-lanes.md)).
- **Another SSH port, or fail2ban:** they thin out guesses. With keys only there's nothing to
  guess.
- **Reboots at a set hour:** each costs a minute or two of data, so `status` asks for one and
  a person picks the time.

## Consequences
- **`pmrt` can still do anything root can:** sudo asks it for no password, and Docker's group
  could mount the whole disk. What changed is the way in and the trail: root's name opens
  nothing, a mistake in the platform's scripts no longer runs as root by default, and sudo
  logs each command that does.
- Every command in `infra/README.md` says `pmrt@` now.
- A rollback from GitHub can't go further back than this change: the older scripts insist on
  root. Going further takes the PC.
- Docker's own packages come from Docker's repository, which the automatic updates leave
  alone: an update restarts every service, so a person picks that time too.
