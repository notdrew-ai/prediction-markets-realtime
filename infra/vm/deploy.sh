#!/usr/bin/env bash
# Deploy the latest main on the server, or go back to an earlier commit of main:
#   deploy.sh             # the latest main
#   deploy.sh <commit>    # roll back: the commit's full 40-character hash
# The "Server" workflow runs it once you approve (infra/README.md). From your PC instead:
#   ssh -i ~/.ssh/pmrt_vps pmrt@<server-ip> bash /opt/pmrt/infra/vm/deploy.sh
#
# Restarts only the services whose image or settings changed, so a deploy that brings no
# new code restarts nothing, and never around a quarter hour (ADR 0032).
# Capture reconnects from its saved market list and the normalizer resumes from
# its checkpoint, so a restart costs about 40 seconds on every connection, recorded as gaps.
set -euo pipefail

# On the quarter hour every token's book is stored, and on the hour a row that's kept for good. A
# restart then marks them as not live, so nothing restarts from 3 minutes before to 2 after.
wait_for_a_quiet_moment() {
  local into left=0
  into=$(($(date +%s) % 900))
  if ((into >= 720)); then
    left=$((900 - into + 120))
  elif ((into < 120)); then
    left=$((120 - into))
  fi
  ((left)) || return 0
  echo "Waiting $left s before anything restarts, to keep away from the quarter hour."
  sleep "$left"
}

main() {
  local want=${1:-}
  [[ $(id -un) == $(stat -c %U /opt/pmrt) ]] || { echo "Run this as $(stat -c %U /opt/pmrt)."; exit 1; }
  cd /opt/pmrt
  [[ -f .env ]] || { echo "No .env: run setup.sh first."; exit 1; }
  exec 9<. # the checkout is its own lock: one deploy, drill or change of owner at a time
  flock -n 9 || { echo "Another deploy is running."; exit 1; }
  if [[ -n $(git status --porcelain --untracked-files=no) ]]; then
    echo "/opt/pmrt has local changes, so nothing was deployed."
    exit 1
  fi

  git fetch -q origin main
  if [[ -n $want ]]; then
    if [[ ! $want =~ ^[0-9a-f]{40}$ ]] || ! git merge-base --is-ancestor "$want" origin/main 2>/dev/null; then
      echo "Not a commit of main (give its full hash), so nothing was deployed."
      exit 1
    fi
    # A commit whose scripts can't answer Actions (or not as this account: those before
    # harden.sh want root) couldn't be left again from there
    local needs=infra/vm/harden.sh
    [[ $EUID -ne 0 ]] || needs=infra/vm/remote.sh
    if ! git cat-file -e "$want:$needs" 2>/dev/null; then
      echo "That commit is older than $needs: go back to it from your PC, by hand."
      exit 1
    fi
  fi
  local from to
  from=$(git rev-parse --short HEAD)
  git checkout -q --detach "${want:-origin/main}"
  to=$(git rev-parse --short HEAD)
  echo "Deploying $from -> $to"

  # Settings added to .env.example since .env was written
  local missing
  missing=$(comm -23 <(grep -oE '^[A-Z_]+=' .env.example | sort) <(grep -oE '^[A-Z_]+=' .env | sort) |
    tr -d '=' | xargs)
  [[ -z $missing ]] || echo "Note: .env doesn't set $missing (see .env.example)."

  # Lane 1's services are a profile (LANES=2 in .env); see compose.yaml
  local lanes
  lanes=$(sed -n 's/^LANES=\([0-9]*\)$/\1/p' .env | tail -n 1)
  local -a profiles=(--profile monitoring)
  case ${lanes:-1} in
    1) ;;
    2) profiles+=(--profile lanes) ;;
    *) echo "LANES in .env must be 1 or 2, not ${lanes}"; exit 1 ;;
  esac
  # The Python services share one image, so it's built once. An attestation would put the time
  # in it: without one, an unchanged image keeps its id, and compose leaves its services alone
  BUILDX_NO_DEFAULT_ATTESTATIONS=1 docker compose "${profiles[@]}" build capture
  wait_for_a_quiet_moment
  # The sink first: it adds a table's new column before the others write it
  docker compose "${profiles[@]}" up -d --wait --wait-timeout 300 sink
  docker compose "${profiles[@]}" up -d --wait --wait-timeout 900 --remove-orphans

  # These read their files when they start, and compose doesn't notice a change inside a
  # mounted file: restart one whose files are newer than it is
  local files service since
  for files in docker/clickhouse docker/monitoring/prometheus docker/monitoring/alertmanager; do
    service=${files##*/}
    since=$(docker inspect -f '{{.State.StartedAt}}' "$(docker compose "${profiles[@]}" ps -q "$service")")
    if [[ -n $(find "$files" -type f -newermt "$since" -print -quit) ]]; then
      echo "Restarting $service: its settings changed"
      docker compose "${profiles[@]}" restart "$service"
    fi
  done

  # A rollback can go to a commit that doesn't have these yet
  if [[ -f infra/vm/missing-results.sh ]]; then
    bash infra/vm/missing-results.sh || echo "Couldn't tell capture which results are missing. The next deploy will."
  fi
  if [[ -f infra/vm/updates.sh ]]; then
    bash infra/vm/updates.sh || echo "Couldn't set up the server's own updates. The next deploy will try again."
  fi
  if [[ -f infra/vm/network.sh ]]; then
    bash infra/vm/network.sh || echo "Couldn't set up who takes packets in. The next deploy will try again."
  fi

  # Every deploy leaves the image it replaced, and build steps, on the disk
  docker image prune -f >/dev/null
  docker builder prune -f --filter until=72h >/dev/null
  docker compose "${profiles[@]}" ps --format 'table {{.Service}}\t{{.Status}}'
}

# This file lives in the checkout it updates, and bash reads a script as it runs:
# calling main once the whole file is read keeps the update from changing it mid-run.
main "$@"
