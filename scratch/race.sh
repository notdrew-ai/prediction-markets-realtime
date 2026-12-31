#!/usr/bin/env bash
# The broker starts after a kill -9 with a long log behind it and little CPU, so that its partitions need
# a while, and a new producer is already sending to each
set -uo pipefail
set -a; source ./.env; set +a
docker compose up -d --wait --wait-timeout 300 redpanda
uv run python scratch/race.py "$1" fill
for cpus in 1.0 0.5 0.3 0.2 0.15 0.1; do
  echo "== $cpus of a CPU"
  docker update --cpus "$cpus" pmrt-redpanda-1 >/dev/null
  timeout 900 uv run python scratch/race.py "$1" starts
done
docker logs pmrt-redpanda-1 2>&1 | grep -E "sync timeout" | grep -oE "\{kafka/[^}]*\} \([a-z_.]*\)" | sort | uniq -c | head -20
docker logs pmrt-redpanda-1 2>&1 | grep -oE "Accepting batch.*first_seq: [0-9]+" | grep -oE "first_seq: [0-9]+" | sort | uniq -c
