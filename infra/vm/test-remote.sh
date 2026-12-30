#!/usr/bin/env bash
# Tests the server's scripts end to end, for a throwaway machine only (CI): the key that
# add-actions-key.sh makes can ask for what remote.sh lists, over a real sshd and sudo, and
# can't do anything else (ADR 0018); alerts.sh asks for its settings without showing them;
# harden.sh moves it all from root to pmrt, then shuts root out; and the server restarts itself
# for updates (ADR 0023) and lets every CPU take packets (ADR 0031). Docker is a stand-in that
# notes its calls, and stand_in.py poses as ntfy and the check outside.
#
#   sudo infra/vm/test-remote.sh    # needs openssh-server; changes the machine
set -euo pipefail

REPO=$(cd "$(dirname "$0")/../.." && pwd)
WORK=$(mktemp -d)
PORT=2222
WEB=http://127.0.0.1:2080
failures=0

check() { # description, wanted exit (0, or "refused" for any other), text the output must have, then the command
  local what=$1 want=$2 text=$3 output status=0
  shift 3
  output=$("$@" 2>&1 </dev/null) || status=$?
  if { [[ $want == 0 && $status -ne 0 ]] || [[ $want == refused && $status -eq 0 ]]; } ||
    ! grep -qF -- "$text" <<<"$output"; then
    echo "FAIL: $what (exit $status)"
    awk '{print "      " $0}' <<<"$output"
    failures=$((failures + 1))
  else
    echo "ok:   $what"
  fi
}

ask() {
  local status=0
  # A deploy waits around a quarter hour, so it's asked at a quiet time unless a test sets the clock
  if [[ $1 =~ ^(deploy|rollback) && ! -s $WORK/clock ]]; then
    date -u -d 2026-12-24T18:50:00Z +%s >"$WORK/clock"
    ask "$1" || status=$?
    : >"$WORK/clock"
    return "$status"
  fi
  HOST_ACCESS=$(cat "$WORK/secret") timeout 60 "$REPO/infra/ask-server.sh" "$1"
}

order() { # what a deploy did, in order: "build slept up"
  sed -nE 's/.* (build) capture$/\1/p; s/.* (slept) .*/\1/p; s/.* (up) -d .*/\1/p' "$WORK/docker-calls" |
    uniq | xargs
}

ssh_with() { # a private key's file, then what ssh takes
  local key=$1
  shift
  timeout 120 ssh -F none -i "$key" -p "$PORT" -o IdentitiesOnly=yes -o BatchMode=yes \
    -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR "$@"
}
raw_ssh() { ssh_with "$WORK/key" "$@"; } # the Actions key without ask-server.sh, as if stolen
admin_ssh() { ssh_with "$WORK/admin" "$@"; } # the key on your PC

plan_restart() { # what Ubuntu's updater does at the end of each run
  /usr/bin/python3 -c '
import types
from importlib.machinery import SourceFileLoader
updater = types.ModuleType("updater")
SourceFileLoader("updater", "/usr/bin/unattended-upgrade").exec_module(updater)
updater.apt_pkg.init_config()
updater.reboot_if_requested_and_needed()'
}

next() { # a time of day: the next time it comes, in UTC
  local at
  at=$(date -d "$1" +%s)
  ((at > $(date +%s))) || at=$(date -d "$1 tomorrow" +%s)
  date -u -d "@$at" '+%F %H:%M UTC'
}

main() {
  [[ $EUID -eq 0 ]] || { echo "Run this as root."; exit 1; }
  [[ ! -e /opt/pmrt ]] || { echo "/opt/pmrt exists: this is for a throwaway machine."; exit 1; }

  # A checkout like the server's: /opt/pmrt, cloned from an origin whose main has two more commits
  chmod 755 "$WORK" # the platform's own account reads some of it; what's secret has its own mode
  git config --system --add safe.directory '*'
  git clone -q "$REPO" "$WORK/source"
  local git=(git -C "$WORK/source" -c user.name=test -c user.email=test@example.com)
  "${git[@]}" checkout -q -B main
  "${git[@]}" rm -q infra/vm/harden.sh
  "${git[@]}" commit -q -m "from before harden.sh"
  older=$("${git[@]}" rev-parse HEAD)
  "${git[@]}" revert --no-edit HEAD >/dev/null
  "${git[@]}" commit -q --allow-empty -m "first"
  first=$("${git[@]}" rev-parse HEAD)
  git clone -q --bare "$WORK/source" "$WORK/origin.git"
  git clone -q --branch main "$WORK/origin.git" /opt/pmrt
  (umask 077 && cp /opt/pmrt/.env.example /opt/pmrt/.env && echo "NTFY_URL=$WEB" >>/opt/pmrt/.env)
  date -u +%FT%T.%NZ >"$WORK/started" # when the stand-in containers "started"
  echo "# changed" >>"$WORK/source/docker/monitoring/alertmanager/alertmanager.yml"
  "${git[@]}" commit -q -a -m "second"
  second=$("${git[@]}" rev-parse HEAD)
  "${git[@]}" push -q "$WORK/origin.git" main
  "${git[@]}" checkout -q -b elsewhere
  "${git[@]}" commit -q --allow-empty -m "not on main"
  stray=$("${git[@]}" rev-parse HEAD)
  "${git[@]}" push -q "$WORK/origin.git" elsewhere

  cat >/usr/local/sbin/docker <<EOF
#!/bin/sh
echo "\$(date +%s) \$*" >>$WORK/docker-calls
case "\$*" in
  *--health) echo '{"ntfy": {"sent": 2, "failed": 0, "dropped": 0}, "heartbeat": {"sent": 9, "failed": 0}}' ;;
  *"pmrt.hostreport --start 2026-12-23T00:00Z --hours 5") echo '{"frames_a_second": {}}' ;;
  *"exec -T clickhouse "*) read -r line; read -r line && echo "asked: \$line" ;;
  *"exec -T sink python -m pmrt.soccer") echo "soccer: compared" ;;
  *"exec -T sink python -m pmrt.prices") echo "prices: Polymarket doesn't answer" >&2; exit 1 ;;
  *"exec -T capture "*missing-results.json) cat >$WORK/missing ;;
  *"exec -T sink nice -n 19 python -m pmrt.analysis") echo "The results stay closed" ;;
  *"exec -T verifier python -m pmrt.verify_live --last") echo "Days in a row without a difference: 7" ;;
  *"exec -T verifier python -m pmrt.verify_live --start 2027-01-08T06:55Z") echo "No difference." ;;
  *"exec -T capture"*" cat "*) cat /proc/net/snmp /proc/net/netstat ;;
  *"run --rm -T restore") echo "Every table is the same as when it was backed up." ;;
  *py-spy*) printf '%s\n' "run (a.py:1);read (b.py:7) 30" "run (a.py:1);read (b.py:8) 10" ;;
  *"ps --services --status running") printf '%s\n' alertlog capture sink ;;
  *"ps -q "*) echo 0123456789ab ;;
  *State.Pid*) cat $WORK/metrics.pid ;;
  inspect*) cat $WORK/started ;;
esac
EOF
  chmod +x /usr/local/sbin/docker
  # A clock that a test can set, for as long as $WORK/clock has a time in it: sleeping moves it on
  cat >/usr/local/sbin/date <<EOF
#!/bin/sh
if [ "\$*" = +%s ] && [ -s $WORK/clock ]; then cat $WORK/clock; else exec /usr/bin/date "\$@"; fi
EOF
  cat >/usr/local/sbin/sleep <<EOF
#!/bin/sh
[ -s $WORK/clock ] || exec /usr/bin/sleep "\$@"
echo "0 slept \$1" >>$WORK/docker-calls
echo \$((\$(cat $WORK/clock) + \$1)) >$WORK/clock
EOF
  chmod +x /usr/local/sbin/date /usr/local/sbin/sleep
  touch "$WORK/docker-calls" "$WORK/missing" "$WORK/clock"
  chmod 666 "$WORK/docker-calls" "$WORK/missing" "$WORK/clock"
  python3 "$REPO/infra/vm/stand_in.py" serve "${WEB##*:}" "$WORK/docker-calls" &
  web=$!

  ssh-keygen -A >/dev/null
  mkdir -p /run/sshd
  /usr/sbin/sshd -p "$PORT" -o PidFile="$WORK/sshd.pid"
  trap 'kill "$web" "$(cat "$WORK/sshd.pid")"' EXIT

  export SSH_CONNECTION="127.0.0.1 50000 127.0.0.1 $PORT"
  bash /opt/pmrt/infra/vm/add-actions-key.sh >"$WORK/secret"
  (umask 077 && base64 -d "$WORK/secret" | jq -j .key >"$WORK/key")

  echo "== What the key can do"
  check "status names the deployed commit" 0 "first" ask status
  check "status counts the heartbeats" 0 "Heartbeats sent: 9, 0 failed" ask status
  # What `last` says on the server, newest first: it starts, and before that it was shut down, or not
  now='reboot   system boot  6.8.0-90-generic 2026-12-26T14:21:03+00:00   still running'
  printf '#!/bin/sh\ncat %s\n' "$WORK/last" >/usr/local/sbin/last
  chmod +x /usr/local/sbin/last
  printf '%s\n' "$now" 'shutdown system down  6.8.0-90-generic 2026-12-26T14:20:05+00:00 - 2026-12-26T14:21:03+00:00  (00:00)' >"$WORK/last"
  chmod 644 "$WORK/last"
  check "status says when the server started, and that it was shut down before" 0 \
    "Last start: 2026-12-26 14:21 UTC, after a clean shutdown" ask status
  printf '%s\n' "$now" 'reboot   system boot  6.8.0-90-generic 2026-12-21T09:00:00+00:00 - 2026-12-26T14:21:03+00:00  (5+05:21)' >"$WORK/last"
  check "or that it wasn't" 0 "without a shutdown before it" ask status
  check "deploy moves to the latest main" 0 "Deploying ${first:0:7}" ask deploy
  check "the checkout is at the latest main" 0 "$second" git -C /opt/pmrt rev-parse HEAD
  check "deploy built the services' one image" 0 "build capture" cat "$WORK/docker-calls"
  check "and started the stack" 0 "up -d --wait" cat "$WORK/docker-calls"
  check "it restarted Alertmanager, whose settings changed" 0 "restart alertmanager" cat "$WORK/docker-calls"
  check "and not Prometheus, whose settings didn't" refused "" grep "restart prometheus" "$WORK/docker-calls"
  check "it handed capture the markets without a result" 0 "asked: SELECT toJSONString" cat "$WORK/missing"
  check "rollback goes to an earlier commit" 0 "-> ${first:0:7}" ask "rollback $first"
  check "the checkout is at that commit" 0 "$first" git -C /opt/pmrt rev-parse HEAD

  echo "== Keeping away from the quarter hour"
  local asked
  for asked in "2026-12-24T18:58:00Z 240" "2026-12-24T19:01:30Z 30" "2026-12-24T19:14:59Z 121"; do
    date -u -d "${asked% *}" +%s >"$WORK/clock"
    : >"$WORK/docker-calls"
    check "a deploy asked for at ${asked:11:8} waits ${asked#* } s" 0 "Waiting ${asked#* } s" ask deploy
    check "after the build, and before anything restarts" 0 "build slept up" order
  done
  for asked in 2026-12-24T18:56:59Z 2026-12-24T19:02:00Z; do
    date -u -d "$asked" +%s >"$WORK/clock"
    : >"$WORK/docker-calls"
    check "one asked for at ${asked:11:8} goes ahead" 0 "Deploying" ask deploy
    check "without waiting" refused "" grep slept "$WORK/docker-calls"
  done
  check "the sink comes first, with the tables' new columns" 0 " sink" sed -n '/ up -d/{p;q}' "$WORK/docker-calls"
  : >"$WORK/clock"
  check "back to the first commit" 0 "-> ${first:0:7}" ask "rollback $first"

  echo "== Restarting for an update"
  local morning='TZ="America/Chicago" 08:20'
  check "a deploy has the server do it by itself" 0 'Automatic-Reboot "true"' apt-config dump Unattended-Upgrade
  check "at 8:20 in the morning in Texas" 0 "Automatic-Reboot-Time \"$(date -d "$morning" +%H:%M)\"" \
    apt-config dump Unattended-Upgrade
  rm -f /run/reboot-required
  check "the status says when none is due" 0 "Waiting for a reboot: no" ask status
  touch /run/reboot-required # as a new kernel does
  check "and when one is" 0 "Waiting for a reboot: yes" ask status
  if [[ -d /run/systemd/system ]]; then
    check "Ubuntu's updater plans it" 0 "" plan_restart
    check "for that time" 0 "planned for $(next "$morning")" ask status
    shutdown -c
  fi
  rm /run/reboot-required

  echo "== Numbers"
  check "measure asks for the platform's own report" 0 "frames_a_second" ask "measure 2026-12-23T00:00Z 5"
  python3 "$REPO/infra/vm/stand_in.py" serve 9118 "$WORK/docker-calls" & # lane 1's capture, for its metrics
  metrics=$!
  echo "$metrics" >"$WORK/metrics.pid" # the "container" whose threads the profile looks at
  sleep 1
  check "profile adds up what py-spy saw" 0 "100.0%  read (b.py)" ask "profile capture-lane1"
  check "and says what a frame cost" 0 "50 us of CPU a frame" ask "profile capture-lane1"
  check "and which threads used it" 0 "Cores by thread: " ask "profile capture-lane1"
  kill "$metrics"
  ask "profile network" >"$WORK/packets" || true
  check "profile network says what the card drops" 0 "the card: " cat "$WORK/packets"
  check "and what TCP makes of the packets capture gets" 0 "TCP in capture: " cat "$WORK/packets"
  check "data asks ClickHouse how complete each day is" 0 "How much of each day (UTC) each lane lost" ask data
  check "and shows what it answers" 0 "asked: SELECT" ask data
  check "data compares soccer's markets with Polymarket's list" 0 "soccer: compared" ask data
  check "and goes on when Polymarket doesn't answer" 0 "Couldn't compare with Polymarket." ask data
  check "analysis runs behind everything else" 0 "The results stay closed" ask analysis
  check "verify shows what the daily checks found" 0 "in a row without a difference: 7" ask verify
  check "or checks a window" 0 "No difference." ask "verify 2027-01-08T06:55Z"
  check "and only that" refused "Verify takes nothing, or a start" ask "verify 2027-01-08T06:55Z; id"

  echo "== Where alerts go"
  check "a drill stops nothing until both are set" refused "nothing was stopped" ask drill
  # Typed in: nothing, not a topic, a topic; then a URL the check doesn't know, and the right one
  python3 "$REPO/infra/vm/stand_in.py" type "" "not a topic" the-topic "$WEB/ping/wrong" "$WEB/ping/right" \
    -- bash /opt/pmrt/infra/vm/alerts.sh >"$WORK/typed" || true
  check "alerts.sh saved a topic and a URL that work" 0 "Saved. The check answered" cat "$WORK/typed"
  check "it said when nothing was pasted" 0 "Nothing arrived" cat "$WORK/typed"
  check "it said when the check didn't answer" 0 "trying it out failed" cat "$WORK/typed"
  check "it never showed either" refused "" grep -E "the-topic|ping/" "$WORK/typed"
  check "the topic is in .env" 0 "NTFY_TOPIC=the-topic" cat /opt/pmrt/.env
  check "the URL is in .env" 0 "HEARTBEAT_URL=$WEB/ping/right" cat /opt/pmrt/.env
  check "which only its owner can read" 0 "600 root" stat -c "%a %U" /opt/pmrt/.env
  check "the alert log restarted to read them" 0 "up -d alertlog" cat "$WORK/docker-calls"

  echo "== Where backups go"
  local known="005aaaaaaaaaaaa0000000001" secret every="005bbbbbbbbbbbb0000000002"
  secret=K005$(printf 's%.0s' {1..27})
  python3 "$REPO/infra/vm/stand_in.py" type "$known" "K005$(printf 'x%.0s' {1..27})" \
    -- env B2="$WEB" bash /opt/pmrt/infra/vm/backups.sh >"$WORK/typed" || true
  check "a wrong key changes nothing" 0 "Backblaze didn't accept that key" cat "$WORK/typed"
  python3 "$REPO/infra/vm/stand_in.py" type "$every" "K005$(printf 'm%.0s' {1..27})" \
    -- env B2="$WEB" bash /opt/pmrt/infra/vm/backups.sh >"$WORK/typed" || true
  check "nor does one that opens every bucket" 0 "isn't for one bucket" cat "$WORK/typed"
  check "so nothing is in .env yet" refused "" grep "^BACKUP_S3_" /opt/pmrt/.env
  python3 "$REPO/infra/vm/stand_in.py" type "" "not a key" "$known" "$secret" \
    -- env B2="$WEB" bash /opt/pmrt/infra/vm/backups.sh >"$WORK/typed" || true
  check "the right one is saved" 0 "Saved. The key opens the bucket the-bucket" cat "$WORK/typed"
  check "it never showed the key" refused "" grep -E "$known|$secret|never-shown" "$WORK/typed"
  check "the bucket's address comes from the key" 0 "BACKUP_S3_URL=https://s3.us-test-005.example.com/the-bucket" \
    cat /opt/pmrt/.env
  check "and so does its region" 0 "BACKUP_S3_REGION=us-test-005" cat /opt/pmrt/.env
  check "the key is in .env" 0 "BACKUP_S3_SECRET=$secret" cat /opt/pmrt/.env
  check "which still only its owner can read" 0 "600 root" stat -c "%a %U" /opt/pmrt/.env
  check "the first backup started" 0 "up -d backup" cat "$WORK/docker-calls"

  echo "== The restore drill"
  check "it restores into a ClickHouse of its own" 0 "Restore drill passed" ask restore-drill
  check "which it throws away" 0 "volume rm -f pmrt_fresh-data" tail -n 1 "$WORK/docker-calls"

  echo "== The drill"
  check "a drill passes once the phone was told, both times" 0 "Drill passed." ask drill
  check "it started what it stopped" 0 "start alertlog capture sink" tail -n 2 "$WORK/docker-calls"
  sed -i 's/^NTFY_TOPIC=.*/NTFY_TOPIC=quiet/' /opt/pmrt/.env
  : >"$WORK/docker-calls"
  check "a drill the phone never hears of fails" refused "Drill failed." \
    env WAIT_S=2 POLL_S=1 bash /opt/pmrt/infra/vm/drill.sh
  check "and still starts everything again" 0 "start alertlog capture sink" cat "$WORK/docker-calls"

  echo "== What it can't"
  check "rollback to a commit that isn't on main" refused "Not a commit of main" ask "rollback $stray"
  check "rollback to a short hash" refused "40-character" ask "rollback ${first:0:7}"
  check "measure with a command after it" refused "Measure takes" ask "measure 2026-12-23T00:00Z 5; id"
  check "a profile of something else" refused "Not allowed" ask "profile redpanda"
  check "another command" refused "Not allowed" ask "cat /opt/pmrt/.env"
  check "a command after an allowed one" refused "Not allowed" ask "status; id"
  # shellcheck disable=SC2016 # meant literally: the server must not expand it either
  check "a command inside a request" refused "Not allowed" ask 'status $(id)'
  check "a second line after a commit" refused "40-character" ask "rollback $first"$'\n'"id"
  check "no command at all (a shell)" refused "Not allowed" raw_ssh pmrt-actions@127.0.0.1
  check "a terminal" refused "PTY allocation request failed" raw_ssh -tt pmrt-actions@127.0.0.1
  check "a tunnel to a service" refused "forwarding failed" raw_ssh -W 127.0.0.1:22 pmrt-actions@127.0.0.1
  check "copying a file" refused "" scp -F none -i "$WORK/key" -P "$PORT" -o BatchMode=yes \
    -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null pmrt-actions@127.0.0.1:/etc/passwd "$WORK/copied"
  check "nothing was copied" refused "" test -e "$WORK/copied"
  check "sudo allows the account that one script" 0 "NOPASSWD: /opt/pmrt/infra/vm/remote.sh" \
    sudo -l -U pmrt-actions
  check "the account can't change its own key" refused "" \
    sudo -u pmrt-actions sh -c 'echo x >>/home/pmrt-actions/.ssh/authorized_keys'

  echo "== A new key turns the old one off"
  cp "$WORK/secret" "$WORK/old"
  bash /opt/pmrt/infra/vm/add-actions-key.sh >"$WORK/secret"
  check "the new key works" 0 "first" ask status
  cp "$WORK/secret" "$WORK/new"
  cp "$WORK/old" "$WORK/secret"
  check "the old key doesn't" refused "Permission denied" ask status
  cp "$WORK/new" "$WORK/secret"

  echo "== From root to an account of its own"
  # What a fresh Ubuntu server has and a CI machine may not
  getent group docker >/dev/null || groupadd docker
  [[ -d /run/systemd/system ]] || ln -sf /bin/true /usr/local/sbin/systemctl
  ssh-keygen -q -t ed25519 -N '' -f "$WORK/admin"
  install -d -m 0700 /root/.ssh
  cat "$WORK/admin.pub" >>/root/.ssh/authorized_keys
  local harden=(bash /opt/pmrt/infra/vm/harden.sh)
  check "before: root logs in with the PC's key" 0 "root" admin_ssh root@127.0.0.1 id -un
  exec 8</opt/pmrt && flock 8
  check "not during a deploy" refused "A deploy is running" admin_ssh root@127.0.0.1 "${harden[@]}"
  exec 8<&-
  # The server's key was made before scripts named the account: no "-u root" in it
  sed -i 's/ -u root / /' /home/pmrt-actions/.ssh/authorized_keys
  check "step 1, as root" 0 "The account pmrt runs /opt/pmrt now" admin_ssh root@127.0.0.1 "${harden[@]}"
  check "a second time changes nothing" 0 "The account pmrt runs" admin_ssh root@127.0.0.1 "${harden[@]}"
  check "the PC's key opens the new account" 0 "pmrt" admin_ssh pmrt@127.0.0.1 id -un
  check "it has the checkout and its passwords" 0 "600 pmrt" stat -c "%a %U" /opt/pmrt/.env
  check "root is told to leave deploys to it" refused "Run this as pmrt" bash /opt/pmrt/infra/vm/deploy.sh
  check "GitHub's secret still works, now as pmrt" 0 "Runs as: pmrt. Root logins: by key" ask status
  check "sudo allows that one script, as pmrt only" 0 "(pmrt) NOPASSWD: /opt/pmrt/infra/vm/remote.sh" \
    sudo -l -U pmrt-actions
  check "step 2, as pmrt" 0 "Root can't log in" admin_ssh pmrt@127.0.0.1 "${harden[@]}"
  kill -HUP "$(cat "$WORK/sshd.pid")" # the machine's own sshd was reloaded, and this is another
  sleep 1
  check "after: root's key opens nothing" refused "Permission denied" admin_ssh root@127.0.0.1 id -un
  check "and passwords aren't asked for" refused "(publickey)" \
    ssh_with /dev/null -o PubkeyAuthentication=no -o LogLevel=INFO pmrt@127.0.0.1 id -un
  check "the new account still opens" 0 "pmrt" admin_ssh pmrt@127.0.0.1 id -un
  check "the status says so" 0 "Root logins: no, password logins: no" ask status
  check "and that updates install themselves" 0 "Automatic security updates: on" ask status
  check "a deploy still works" 0 "Deploying ${first:0:7}" ask deploy
  local queue
  queue=/sys/class/net/$(ip -o route show default | sed -n '1s/.* dev \([^ ]*\).*/\1/p')/queues/rx-0
  check "every CPU takes packets" 0 "$(printf '%x' $(((1 << $(nproc)) - 1)))" cat "$queue/rps_cpus"
  check "after a restart too" 0 "enabled" systemctl is-enabled pmrt-network.service
  check "and more of them can wait" 0 "= 10000" sysctl net.core.netdev_max_backlog
  check "that can be undone" 0 "the way Ubuntu comes again" \
    admin_ssh pmrt@127.0.0.1 bash /opt/pmrt/infra/vm/network.sh undo
  check "with as few waiting as before" 0 "= 1000" sysctl net.core.netdev_max_backlog
  check "with nothing left of it" 0 "no" bash -c "grep -q '[1-9a-f]' $queue/rps_cpus && echo yes || echo no"
  check "a rollback too" 0 "-> ${first:0:7}" ask "rollback $first"
  check "but not to scripts that only root can run" refused "older than infra/vm/harden.sh" ask "rollback $older"
  admin_ssh pmrt@127.0.0.1 bash /opt/pmrt/infra/vm/add-actions-key.sh >"$WORK/secret"
  check "pmrt can make a new key for GitHub" 0 "Runs as: pmrt" ask status
  check "undo, as pmrt" 0 "Root can log in" admin_ssh pmrt@127.0.0.1 "${harden[@]}" undo
  kill -HUP "$(cat "$WORK/sshd.pid")"
  sleep 1
  check "root's key works again" 0 "root" admin_ssh root@127.0.0.1 id -un
  check "and passwords still don't" 0 "Root logins: by key, password logins: no" ask status

  ((failures == 0)) || { echo "$failures failed"; exit 1; }
  echo "All passed."
}

main "$@"
