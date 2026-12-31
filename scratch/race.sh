#!/usr/bin/env bash
# The broker starts with a log of some GB, short of CPU, while a new producer is already sending
set -uo pipefail
set -a; source ./.env; set +a
docker compose up -d --wait --wait-timeout 300 redpanda
uv run python scratch/race.py fill
docker compose exec -T redpanda du -sh /var/lib/redpanda/data | tail -1
for round in $(seq 1 "${ROUNDS:-16}"); do
  docker compose stop redpanda >/dev/null 2>&1
  docker update --cpus "${CPUS:-0.5}" pmrt-redpanda-1 >/dev/null
  since=$(date -u +%FT%TZ)
  uv run python scratch/race.py "$1" & sender=$!
  sleep 3; docker start pmrt-redpanda-1 >/dev/null
  wait "$sender"
  docker logs --since "$since" pmrt-redpanda-1 2>&1 | grep -E "Accepting batch from unknown|sync timeout.*raw" | grep -oE "Accepting batch.*first_seq: [0-9]+|sync timeout.*" | cut -c1-200 | head -4
done
