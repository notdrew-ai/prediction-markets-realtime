#!/usr/bin/env bash
# Proves that the newest backup restores: downloads it from the bucket into an empty,
# throwaway ClickHouse next to the real one, compares every table's rows and values with what
# was backed up, and throws it away again. Prints counts only.
#
# Started by the Server workflow (`restore-drill`), or by hand from the checkout:
#   infra/vm/restore-drill.sh
# It uses some CPU for a few minutes, so not during an evening you want to measure.
set -euo pipefail
cd "$(dirname "$0")/../.."

COMPOSE=(docker compose -f compose.yaml -f docker/restore.compose.yaml)

throw_away() {
  "${COMPOSE[@]}" rm -fsv restore clickhouse-fresh >/dev/null 2>&1 || true
  docker volume rm -f pmrt_fresh-data >/dev/null 2>&1 || true
}

main() {
  exec 9<. # the same lock as deploy.sh
  flock -n 9 || { echo "A deploy is running, so nothing was started."; exit 1; }
  throw_away # what a drill that was cut off left behind
  trap throw_away EXIT
  local started=$SECONDS answer
  "${COMPOSE[@]}" up -d --wait --wait-timeout 180 clickhouse-fresh >/dev/null 2>&1 ||
    { echo "The empty ClickHouse didn't start."; exit 1; }
  # Its log can name the bucket, so only its answer is shown
  answer=$("${COMPOSE[@]}" run --rm -T restore 2>/dev/null) || true
  echo "$answer"
  if [[ $answer != *"Every table is the same as when it was backed up."* ]]; then
    echo "Restore drill failed."
    exit 1
  fi
  echo "Restore drill passed, in $((SECONDS - started)) s."
}

main "$@"
