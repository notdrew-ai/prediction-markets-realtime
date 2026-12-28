#!/usr/bin/env bash
# Hands capture every market the store has no result for, or not what it had traded. Capture leaves
# out the ones that are still listed, and asks Polymarket's API about the others, until it knows
# (ADR 0029). That fills in what closed before capture kept such a list or asked what was traded,
# and what closed between a backup and its restore on a new server. deploy.sh runs this after
# every update; after a restore, by hand:
#
#   infra/vm/missing-results.sh
set -euo pipefail
cd "$(dirname "$0")/../.."

services=$(docker compose --profile lanes ps --services --status running | grep '^capture')
# shellcheck disable=SC2016 # the container's own shell fills these in
markets=$(docker compose exec -T clickhouse sh -c \
  'exec clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --format TSVRaw' <<<"
SELECT toJSONString(groupUniqArray(market_id)) FROM pm.outcomes
WHERE market NOT IN (SELECT market FROM pm.lifecycle WHERE kind = 'market_closed' AND volume_usd IS NOT NULL)")

for service in $services; do # each lane takes its own markets from the same list
  docker compose --profile lanes exec -T "$service" sh -c \
    'cd /var/lib/pmrt && cat >missing-results.tmp && mv missing-results.tmp missing-results.json' <<<"$markets"
done
echo "Capture will ask for the results the store doesn't have, after its next listing."
