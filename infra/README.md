# Infrastructure

The platform runs on one Contabo Cloud VPS 6 in US Central (6 vCPUs, 12 GB of memory, a
200 GB SSD, Ubuntu 24.04) with Docker Compose, for $11.95 a month, month to month
([ADR 0016](../docs/adr/0016-paid-vps.md)). Every service port is bound to 127.0.0.1,
the firewall lets in SSH only, and SSH takes keys only, for an account that isn't root.

## 1. Order it

Contabo, Cloud VPS 6: region United States (Central), 200 GB SSD, Ubuntu 24.04, a
1-month term, no Auto Backup. The order asks for a root password: generate one and keep
it in a password manager. Contabo emails the server's IP address.

## 2. Put your SSH key on it

Once, with the root password, which SSH asks for one last time. In PowerShell on Windows:

```powershell
ssh-keygen -t ed25519 -f $HOME\.ssh\pmrt_vps -C pmrt-vps   # only if you have no key yet
type $HOME\.ssh\pmrt_vps.pub | ssh root@<server-ip> "mkdir -p ~/.ssh && chmod 700 ~/.ssh && cat >> ~/.ssh/authorized_keys && chmod 600 ~/.ssh/authorized_keys"
```

On macOS or Linux: `ssh-copy-id -i ~/.ssh/pmrt_vps.pub root@<server-ip>`.

## 3. Set it up and start it (`vm/setup.sh`)

```bash
ssh -t -i ~/.ssh/pmrt_vps root@<server-ip> \
  'bash <(curl -fsSL https://raw.githubusercontent.com/notdrew-ai/prediction-markets-realtime/main/infra/vm/setup.sh)'
```

It turns off password logins (after checking that root has a key), turns on the firewall (SSH
only), installs Docker from Docker's repository and chrony for the clock, adds 2 GB of
swap, clones the code to `/opt/pmrt`, writes `/opt/pmrt/.env` with new random passwords
(readable by its owner only, never printed), asks where alerts go
([below](#alerts-to-your-phone); Enter three times skips a question), makes the account
that runs it all, `pmrt`, starts the stack with monitoring and checks that capture is
streaming. It's safe to run again.

## 4. Turn root logins off (`vm/harden.sh`)

`pmrt` has your SSH key, sudo and Docker, and owns `/opt/pmrt`
([ADR 0023](../docs/adr/0023-own-account.md)). Log in as it once to finish:

```bash
ssh -i ~/.ssh/pmrt_vps pmrt@<server-ip> bash /opt/pmrt/infra/vm/harden.sh
```

That login proves the new account works before the script turns root's logins off, so it
can't lock you out. Add `undo` at the end to let root in by key again. If SSH itself ever
breaks, the provider's console still takes root's password.

A server set up before `harden.sh` existed runs everything as root: run the same command as
`root@` first (it makes the account and hands it the platform, without a restart), then as
`pmrt@`.

**Security updates** install themselves every day, and `status` (step 6) shows the last run. If one
needs a restart, the server restarts itself at the next 8:20 in the morning in Texas, and `status`
shows when. The stack starts again by itself, which the smoke test proves by restarting Docker.
`sudo shutdown -c` calls a planned restart off, and `sudo reboot` does it now.

**Packets:** the server's network card has one queue, so one CPU takes in every packet, and some were
lost whenever it was busy. So the last CPU does nothing else, and the platform runs on the other five
([ADR 0031](../docs/adr/0031-a-cpu-for-the-card.md)). Every deploy sets this (`network.sh`), at once
and without restarting anything, and it's set again when the server restarts.
`bash /opt/pmrt/infra/vm/network.sh undo` puts back what Ubuntu comes with.

One thing stays yours to time, because it restarts every service: `sudo apt-get update && sudo
apt-get upgrade` now and then for Docker, which comes from Docker's own repository.

## Two lanes

On a host whose cores are slow, give each stage two cores ([ADR 0017](../docs/adr/0017-lanes.md)):
add `LANES=2` to `/opt/pmrt/.env`, then deploy (step 6). The setup and deploy scripts start
lane 1's services whenever `.env` says `LANES=2`.

## 5. Let GitHub Actions deploy, with your approval (once)

The [`Server` workflow](../.github/workflows/server.yml) can ask the server for `status`,
`deploy`, `rollback`, `drill`, `measure`, `profile`, `data`, `analysis`, `verify` or
`restore-drill`, and nothing else, and each run waits until you approve it ([ADR 0018](../docs/adr/0018-approved-deploys.md)).

1. On GitHub: Settings → Environments → New environment, named `production`. Turn on
   **Required reviewers** and add yourself. Under **Deployment branches and tags**, choose
   selected branches and add `main`.
2. Make the key. In PowerShell this deploys the latest `main`, then puts the secret in your
   clipboard without showing it:

   ```powershell
   ssh -i $HOME\.ssh\pmrt_vps pmrt@<server-ip> "bash /opt/pmrt/infra/vm/deploy.sh >&2 && bash /opt/pmrt/infra/vm/add-actions-key.sh" | Set-Clipboard
   ```

3. Back in the `production` environment: Add environment secret, name `HOST_ACCESS`, paste.
   Paste it nowhere else. Running step 2 again makes a new key and turns the old one off.

## 6. Deploy changes, or roll back (`vm/deploy.sh`)

Actions → **Server** → Run workflow, pick `deploy`, then approve the run (the GitHub app
sends a notification). It moves `/opt/pmrt` to the latest `main` and restarts what changed: nothing,
if only the documentation did.
It restarts nothing within 3 minutes before or 2 minutes after a quarter hour, when every book is
stored: it waits, and says so ([ADR 0032](../docs/adr/0032-deploys-wait.md)).
Capture reconnects from its saved market list and the normalizer resumes from its
checkpoint, so a restart costs about 40 seconds on every connection, recorded as gaps. A deploy also
has capture ask what every market paid that the store has no result for
([ADR 0029](../docs/adr/0029-results-from-the-listing.md)).

To roll back, pick `rollback` and give the full hash of the commit of `main` to go back to.
To see how the server is doing, pick `status`. For numbers to quote, `measure` with a start and
a number of hours, such as `2026-12-23T00:00Z 5`, gives the load, each process's CPU, how far
behind the normalizers ran and what was going on when they were slowest, how fast the broker and
the disk answered, and what went wrong (`python -m pmrt.hostreport`). `profile` with a service's
name shows where it spends its time right now, and in which threads, and `profile network` where
packets get lost on the way to capture. `data` counts what's stored:
how complete each of the last days is, how many resolved markets the analysis can use, and where
their results came from. Then it compares the store with Polymarket: how many of the soccer markets it
lists for the next 6 days have a book, and whether the analysis can tell them from other sports'
(`pmrt.soccer`), how close the one query's price is to its price history, and why where it isn't the same
(`pmrt.prices`), and how many of the markets that closed yesterday it missed, and why (`pmrt.missed`).
`analysis` does the calculation of [ADR 0035](../docs/adr/0035-the-method.md): on shuffled results until
every match has been played, and then on the real ones.
`verify` prints what the daily checks of the store found, or, with a start such as `2027-01-08T06:55Z`
within the last 6 hours, checks the 35 minutes from then on, which takes up to an hour
([ADR 0037](../docs/adr/0037-the-daily-check.md)).

From your PC instead, for example if GitHub is down:

```bash
ssh -i ~/.ssh/pmrt_vps pmrt@<server-ip> bash /opt/pmrt/infra/vm/deploy.sh            # the latest main
ssh -i ~/.ssh/pmrt_vps pmrt@<server-ip> bash /opt/pmrt/infra/vm/deploy.sh <commit>   # roll back
```

## Alerts to your phone

Two things ring your phone ([ADR 0015](../docs/adr/0015-phone-alerts.md)): the platform's
own alerts, and a check outside the server for when the server itself is gone. Both are
free.

1. **The app:** install ntfy and subscribe to a topic name nobody could guess. The name is
   the topic's only key, so keep it private.
2. **The check:** make a free account at [healthchecks.io](https://healthchecks.io), then a
   check with a simple schedule: period **2 minutes**, grace time **5 minutes**. Under
   Integrations, add **ntfy** with the same topic, and **Max priority** for "down" events.
   Leave the email integration on, in case ntfy is what's down.
3. **Tell the server.** Copy the check's ping URL, then:

   ```powershell
   ssh -t -i $HOME\.ssh\pmrt_vps pmrt@<server-ip> "bash /opt/pmrt/infra/vm/alerts.sh"
   ```

   It asks for whichever of the two isn't set, tries it out, and saves it in `.env` without
   showing it. To replace one later, put its name after the command: `NTFY_TOPIC` or
   `HEARTBEAT_URL`.
4. **Try it:** Actions → **Server** → `drill`. The phone must ring within 10 minutes.

## Backups

Every day the tables kept for good go to a private bucket at Backblaze B2
([ADR 0024](../docs/adr/0024-backups.md)): about 3 GB a month, and the first 10 GB are free,
without a card. To store more than that, or restore more than 1 GB in a day, add a card and raise both
caps under **Caps & Alerts**; $1 a day each is plenty.

1. **An account:** [backblaze.com](https://www.backblaze.com/sign-up/cloud-storage), B2 Cloud
   Storage. Choose the region when you sign up; it can't be changed later.
2. **A bucket:** Buckets → **Create a Bucket**, any name nobody has taken yet, **Private**. Leave
   Object Lock off.
3. **A key for that bucket only:** Application Keys → **Add a New Application Key**. Under **Allow
   Access to Bucket(s)** pick the bucket, and **Read and Write**. It shows a keyID and an
   applicationKey, the second one only once, so leave the page open.
4. **Tell the server:**

   ```powershell
   ssh -t -i $HOME\.ssh\pmrt_vps pmrt@<server-ip> "bash /opt/pmrt/infra/vm/backups.sh"
   ```

   It asks for the two, without showing them, checks them with Backblaze, saves them in `.env`
   with the bucket's address, and starts the first backup.
5. **See that it restores:** Actions → **Server** → `restore-drill`. It downloads the newest backup
   into an empty, throwaway ClickHouse and compares every table. `status` says how old the newest
   one is, and `BackupStale` rings your phone after 26 hours without one.

To turn backups off, take the four `BACKUP_S3_` lines out of `/opt/pmrt/.env` and deploy. To bring
the data back after losing the server, see
[the runbook](../docs/runbook.md#restoring-a-backup).

## Dashboards

Grafana, Prometheus and Alertmanager listen on 127.0.0.1 only. Reach Grafana through an
SSH tunnel: `ssh -i ~/.ssh/pmrt_vps -L 3000:127.0.0.1:3000 pmrt@<server-ip>`, then open
http://localhost:3000 (user `admin`; the password is `GRAFANA_ADMIN_PASSWORD` in
`/opt/pmrt/.env`).

## Firewall

`ufw` allows SSH and nothing else. Docker publishes nothing outside 127.0.0.1, so its own
iptables rules open nothing either. Docker adds them after ufw's when it starts; don't run
`iptables-restore` while Docker runs, because it removes them (restart Docker if you do).
