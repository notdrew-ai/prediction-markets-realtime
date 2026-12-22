#!/usr/bin/env bash
# Deploy the latest main on the server, from your PC:
#   ssh -i ~/.ssh/pmrt_vps root@<server-ip> bash /opt/pmrt/infra/vm/deploy.sh
#
# Rebuilds and restarts only the services whose image or settings changed.
# Capture reconnects from its saved market list and the normalizer resumes from
# its checkpoint, so a restart costs seconds of data, recorded as gaps.
set -euo pipefail

main() {
  cd /opt/pmrt
  [[ -f .env ]] || { echo "No .env: run setup.sh first."; exit 1; }
  if [[ -n $(git status --porcelain --untracked-files=no) ]]; then
    echo "/opt/pmrt has local changes, so nothing was deployed."
    exit 1
  fi

  git fetch -q origin main
  local from to
  from=$(git rev-parse --short HEAD)
  git checkout -q --detach origin/main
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
  docker compose "${profiles[@]}" up -d --build --wait --wait-timeout 900 --remove-orphans
  docker compose "${profiles[@]}" ps --format 'table {{.Service}}\t{{.Status}}'
}

# This file lives in the checkout it updates, and bash reads a script as it runs:
# calling main once the whole file is read keeps the update from changing it mid-run.
main "$@"
