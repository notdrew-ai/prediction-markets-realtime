#!/usr/bin/env bash
# Two lanes and the monitoring, as on the server: ten minutes with main's list, then a restart of
# both captures that adds $WHAT's markets, as the deploy will, and $MINUTES more.
set -euo pipefail
compose=(docker compose --profile monitoring --profile lanes)
mkdir -p out
echo "runner: $(lscpu | sed -n 's/^Model name: *//p') x $(nproc), $(free -g | awk 'NR == 2 {print $2}') GB"
LOAD=none "${compose[@]}" up -d --wait --wait-timeout 300 --scale grafana=0
sleep 600
date -u +%FT%H:%MZ > out/added-at
echo "== $(date -u +%T): both captures restart, with: $WHAT"
LOAD=$WHAT "${compose[@]}" up -d --no-deps capture capture-lane1
until=$((SECONDS + MINUTES * 60))
while ((SECONDS < until)); do
  docker stats --no-stream --format '{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}' | sed "s/^/$(date +%s)\t/" >> out/stats.tsv
  awk '/MemAvailable/ {print systime() "\t" $2}' /proc/meminfo >> out/available.tsv
  sleep 55
done
echo "== the listings and what each brought (capture's own log: counts only)"
for service in capture capture-lane1; do
  "${compose[@]}" logs --no-color --no-log-prefix "$service" | grep -E 'universe: |universe refreshed|reconnecting from the saved' | tail -n 60 | cut -c1-170
done
