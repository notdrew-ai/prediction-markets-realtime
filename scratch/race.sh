#!/usr/bin/env bash
# A new producer sends to partitions that are only just coming up: new ones (many short rounds), and
# old ones while the broker starts after a kill -9, short of CPU
set -uo pipefail
set -a; source ./.env; set +a
docker compose up -d --wait --wait-timeout 300 redpanda
docker update --cpus "${CPUS:-0.3}" pmrt-redpanda-1 >/dev/null
echo "== new partitions"
uv run python scratch/race.py "$1" new
echo "== the broker starts"
uv run python scratch/race.py "$1" starts
docker logs pmrt-redpanda-1 2>&1 | grep -cE "Accepting batch from unknown"
docker logs pmrt-redpanda-1 2>&1 | grep -oE "Accepting batch.*first_seq: [0-9]+" | grep -oE "first_seq: [0-9]+" | sort | uniq -c
