#!/usr/bin/env bash
# What GitHub Actions can ask this server to do, and nothing else (ADR 0018).
#
# sshd runs this script for the Actions key, whatever command the client asked for: it's
# the forced command in that account's authorized_keys (infra/vm/add-actions-key.sh). The
# request arrives as one string and must match a line below exactly:
#
#   status              the deployed commit, the containers, disk, and the main numbers
#   deploy              the latest main (infra/vm/deploy.sh)
#   rollback <commit>   an earlier commit of main, by its full 40-character hash
#   drill               stop everything until the phone says so, then start it (infra/vm/drill.sh)
#   measure <start> <hours>   what the platform did then: load, CPU, lag, gaps (pmrt.hostreport)
#   profile <service>   where that service spends its time now (infra/vm/profile.py)
#   profile network     where packets get lost on the way to capture (infra/vm/packets.py)
#   data                what's stored, in counts: how complete each day is (infra/vm/data.sh)
#   analysis            whether thin books explain the miss, once it may say so (pmrt.analysis)
#   verify              what the daily checks of the store found (pmrt.verify_live)
#   verify <start>      check the 35 minutes from then on, now; it takes up to an hour
#   restore-drill       the newest backup, into an empty ClickHouse (infra/vm/restore-drill.sh)
#
# Everything it prints lands in a public Actions log, so it prints no address, no setting
# from .env and no service's own log lines.
set -euo pipefail

DIR=/opt/pmrt
PROMETHEUS=http://127.0.0.1:9090
UPDATES_RAN=/var/lib/apt/periodic/unattended-upgrades-stamp # apt touches it after each run
PLANNED=/run/systemd/shutdown/scheduled                     # there while a restart is planned

# Run a script to the end even if the connection drops halfway, and show its output: a
# deploy cut off in the middle could leave services stopped.
detached() {
  local log pid status=0
  log=$(mktemp /var/tmp/pmrt-remote.XXXXXX)
  setsid nohup "$@" >"$log" 2>&1 </dev/null &
  pid=$!
  tail -n +1 -f --pid="$pid" "$log"
  wait "$pid" || status=$?
  rm -f "$log"
  return "$status"
}

ask() { # a label and a PromQL expression: one line per series it returns
  curl -fsS -m 10 --get --data-urlencode "query=$2" "$PROMETHEUS/api/v1/query" |
    jq -r --arg label "$1" '.data.result[] | $label
      + (if .metric.lane then " (lane \(.metric.lane))" else "" end)
      + ": \(.value[1] | tonumber * 1000 | round / 1000)"'
}

access() { # who runs this, who can log in, and whether updates install themselves
  local sshd root passwords planned updates=off ran=never reboot=no
  sshd=$(sudo -n sshd -T -C user=root,host=x,addr=192.0.2.1)
  root=$(awk '$1 == "permitrootlogin" {print $2 ~ /password/ ? "by key" : $2}' <<<"$sshd")
  passwords=$(awk '$1 == "passwordauthentication" {print $2}' <<<"$sshd")
  [[ $(apt-config shell on APT::Periodic::Unattended-Upgrade) == "on='1'" ]] && updates=on
  if [[ -e $UPDATES_RAN ]]; then ran=$(date -u -r "$UPDATES_RAN" '+%F %H:%M UTC'); fi
  if [[ -e /run/reboot-required ]]; then
    reboot=yes
    planned=$(sed -n 's/^USEC=\([0-9]*\)[0-9]\{6\}$/\1/p' "$PLANNED" 2>/dev/null || true)
    [[ -z $planned ]] || reboot="yes, planned for $(date -u -d "@$planned" '+%F %H:%M UTC')"
  fi
  echo "Runs as: $(id -un). Root logins: $root, password logins: $passwords"
  echo "Automatic security updates: $updates, last run $ran. Waiting for a reboot: $reboot"
}

last_start() { # and whether a shutdown came before it: a power cut leaves no record of one
  local starts
  starts=$(TZ=UTC last -x --time-format iso reboot shutdown 2>/dev/null | head -n 2) || true
  [[ $starts == reboot* ]] || return 0
  awk 'NR == 1 {printf "Last start: %s UTC, ", substr($5, 1, 10) " " substr($5, 12, 5)}
    NR == 2 {how = $1 == "shutdown" ? "after a clean shutdown" : "without a shutdown before it"}
    END {print how ? how : "its first"}' <<<"$starts"
}

phone() { # what the alert log has sent since it started: counts only
  docker compose --profile monitoring exec -T alertlog python -m pmrt.alertlog --health 2>/dev/null |
    jq -r '"Sent to the phone: " + (if .ntfy then "\(.ntfy.sent), \(.ntfy.failed + .ntfy.dropped) failed" else "off (no NTFY_TOPIC)" end),
      "Heartbeats sent: " + (if .heartbeat then "\(.heartbeat.sent), \(.heartbeat.failed) failed" else "off (no HEARTBEAT_URL)" end)' ||
    echo "The alert log doesn't answer."
}

status() {
  local backups
  cd "$DIR"
  echo "Commit: $(git log -1 --format='%h, %cs: %s')"
  echo "Server: $(uptime -p), load$(uptime | sed 's/.*load average://')"
  last_start
  df -h / | awk 'NR == 2 {print "Disk: " $3 " of " $2 " used (" $5 ")"}'
  access
  docker compose --profile monitoring --profile lanes ps --format 'table {{.Service}}\t{{.Status}}'
  phone
  if ! curl -fsS -m 5 -o /dev/null "$PROMETHEUS/-/ready"; then
    echo "Prometheus doesn't answer, so no numbers."
    return
  fi
  ask "Frames a second" 'sum by (lane) (rate(pmrt_capture_frames_total[5m]))'
  ask "Normalizer behind, in seconds" \
    'timestamp(pmrt_normalizer_newest_received_timestamp_seconds) - pmrt_normalizer_newest_received_timestamp_seconds'
  ask "Rows stored a second" 'sum(rate(pmrt_sink_rows_total[5m]))'
  ask "Markets that closed and have no result yet" 'pmrt_capture_results_waiting'
  backups=$(ask "Hours since the newest backup" \
    '(time() - pmrt_backup_newest_timestamp_seconds) / 3600 and pmrt_backup_on == 1')
  echo "${backups:-Backups: off (no BACKUP_S3_URL)}"
  ask "Gaps recorded in the last 24 hours" 'sum(increase(pmrt_normalizer_rows_total{kind="gap"}[24h]))'
  # Counted since the normalizers started, for right after a deploy: all books come again then
  ask "Books that came again after a gap" 'sum(pmrt_normalizer_books_until_gaps_total)'
  ask "Of those, had missed a change before it" \
    'sum(pmrt_normalizer_books_until_gaps_total{result="a change missed"})'
  echo "Alerts firing: $(curl -fsS -m 10 "$PROMETHEUS/api/v1/alerts" | jq -r '
    [.data.alerts[] | select(.state == "firing" and .labels.severity != "none") | .labels.alertname]
    | if length == 0 then "none" else unique | join(", ") end')"
}

main() {
  [[ $(id -un) == $(stat -c %U /opt/pmrt) ]] || { echo "Run this as $(stat -c %U /opt/pmrt)."; exit 1; }
  local request=${1:-} commit start hours
  case $request in
    status) status ;;
    deploy) detached bash "$DIR/infra/vm/deploy.sh" ;;
    "rollback "*)
      commit=${request#rollback }
      if [[ ! $commit =~ ^[0-9a-f]{40}$ ]]; then
        echo "Rollback takes a commit's full 40-character hash."
        exit 1
      fi
      detached bash "$DIR/infra/vm/deploy.sh" "$commit"
      ;;
    drill) detached bash "$DIR/infra/vm/drill.sh" ;;
    "measure "*)
      if [[ ! $request =~ ^measure\ [0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}Z\ [1-9][0-9]{0,2}$ ]]; then
        echo "Measure takes a start and a number of hours, such as: measure 2026-12-23T00:00Z 5"
        exit 1
      fi
      read -r _ start hours <<<"$request"
      cd "$DIR"
      # From the sink's container, which can log in to ClickHouse: the gaps are there
      docker compose exec -T sink python -m pmrt.hostreport --start "$start" --hours "$hours"
      ;;
    "profile capture" | "profile capture-lane1" | "profile normalizer" | "profile normalizer-lane1" | "profile sink")
      cd "$DIR"
      python3 "$DIR/infra/vm/profile.py" "${request#profile }"
      ;;
    "profile network")
      cd "$DIR"
      python3 "$DIR/infra/vm/packets.py"
      ;;
    data) bash "$DIR/infra/vm/data.sh" ;;
    analysis) # it computes for some minutes, so behind everything else
      cd "$DIR"
      docker compose exec -T sink nice -n 19 python -m pmrt.analysis
      ;;
    verify)
      cd "$DIR"
      docker compose exec -T verifier python -m pmrt.verify_live --last
      ;;
    "verify "*)
      if [[ ! $request =~ ^verify\ [0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}Z$ ]]; then
        echo "Verify takes nothing, or a start within the last 6 hours, such as: verify 2027-01-08T06:55Z"
        exit 1
      fi
      cd "$DIR"
      docker compose exec -T verifier python -m pmrt.verify_live --start "${request#verify }"
      ;;
    restore-drill) detached bash "$DIR/infra/vm/restore-drill.sh" ;;
    *)
      echo "Not allowed. This key can ask for: status, deploy, rollback <commit>, drill," \
        "measure <start> <hours>, profile <service or network>, data, analysis, verify, verify <start>, restore-drill"
      exit 1
      ;;
  esac
}

# A deploy replaces this file while it runs: bash has read all of it before main starts.
main "$@"
