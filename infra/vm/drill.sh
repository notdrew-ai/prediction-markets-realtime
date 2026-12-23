#!/usr/bin/env bash
# Proves that a dead server rings the phone: stops the whole stack, waits until the check
# outside this server has said so on the phone's ntfy topic, starts the stack again, and
# waits for the all-clear. Prints how long each took, never the topic or a message.
#
# Started by the Server workflow (`drill`), or from your PC:
#   ssh -i ~/.ssh/pmrt_vps pmrt@<server-ip> bash /opt/pmrt/infra/vm/drill.sh
# It costs about 8 minutes of data, recorded as gaps. Whatever goes wrong, it starts the
# stack again before it ends.
set -euo pipefail

GOAL_S=600            # the phone must ring within 10 minutes of the stop
WAIT_S=${WAIT_S:-720} # how long to wait for it before starting again anyway
POLL_S=${POLL_S:-10}
COMPOSE=(docker compose --profile monitoring --profile lanes)

say() { echo "$(date -u +%H:%M:%S) UTC  $*"; }
took() { printf '%d min %02d s' "$(($1 / 60))" "$(($1 % 60))"; }
setting() { sed -n "s/^$1=//p" .env | tail -n 1; }

heard() { # DOWN or UP, since when: the time the check's message reached the topic, if it has
  # The topic goes in on standard input: a command's arguments show up in `ps`
  printf 'url = "%s/%s/json?poll=1&since=%s"\n' "${ntfy%/}" "$topic" "$2" |
    curl -fsS -m 15 --config - 2>/dev/null |
    jq -rs --arg end " is $1" --argjson since "$2" '[.[] | select(.event == "message"
      and .time >= $since and ((.title // "") | endswith($end))) | .time] | min // empty'
}

wait_for() { # DOWN or UP, since when
  local at deadline=$((SECONDS + WAIT_S))
  while ((SECONDS < deadline)); do
    at=$(heard "$1" "$2" || true)
    if [[ -n $at ]]; then echo "$at"; return 0; fi
    sleep "$POLL_S"
  done
  return 1
}

start_again() {
  local output
  say "Starting them again"
  for _ in 1 2 3; do
    output=$("${COMPOSE[@]}" start "${services[@]}" 2>&1) && return
    sleep 10
  done
  tail -n 5 <<<"$output"
  say "Something didn't start. A deploy starts everything: run one now"
  return 1
}

main() {
  [[ $(id -un) == $(stat -c %U /opt/pmrt) ]] || { echo "Run this as $(stat -c %U /opt/pmrt)."; exit 1; }
  cd /opt/pmrt
  local stopped started at beats rang=false cleared=false
  topic=$(setting NTFY_TOPIC) ntfy=$(setting NTFY_URL)
  ntfy=${ntfy:-https://ntfy.sh}
  if [[ -z $topic || -z $(setting HEARTBEAT_URL) ]]; then
    echo "NTFY_TOPIC and HEARTBEAT_URL must be set first (infra/README.md), so nothing was stopped."
    exit 1
  fi
  exec 9<. # the same lock as deploy.sh
  flock -n 9 || { echo "A deploy is running, so nothing was stopped."; exit 1; }
  beats=$("${COMPOSE[@]}" exec -T alertlog python -m pmrt.alertlog --health 2>/dev/null |
    jq '.heartbeat.sent // 0' || true)
  if ((${beats:-0} == 0)); then
    echo "No heartbeat has gone out since the alert log started, so nothing was stopped."
    exit 1
  fi
  mapfile -t services < <("${COMPOSE[@]}" ps --services --status running)

  stopped=$(date +%s)
  say "Stopping all ${#services[@]} services (heartbeats sent until now: $beats)"
  trap start_again EXIT
  "${COMPOSE[@]}" stop "${services[@]}" >/dev/null 2>&1
  say "Stopped. Waiting for the phone"
  if at=$(wait_for DOWN "$stopped"); then
    say "The phone was told the server is down $(took $((at - stopped))) after the stop"
    ((at - stopped > GOAL_S)) || rang=true
  else
    say "The phone wasn't told within $(took "$WAIT_S")"
  fi

  trap - EXIT
  started=$(date +%s)
  start_again
  if at=$(wait_for UP "$started"); then
    say "The phone was told it's back $(took $((at - started))) after the restart"
    cleared=true
  else
    say "No all-clear within $(took "$WAIT_S")"
  fi
  "${COMPOSE[@]}" ps --format 'table {{.Service}}\t{{.Status}}'
  if $rang && $cleared; then echo "Drill passed."; else echo "Drill failed."; exit 1; fi
}

main "$@"
