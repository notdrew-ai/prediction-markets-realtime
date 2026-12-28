#!/usr/bin/env bash
# Chaos test: run the whole platform from compose on the live market channel, break each
# part in turn, drain, then check that nothing was lost inside the platform or stored
# twice. Prometheus and Alertmanager run alongside, so the same failures also test the
# alerts (pmrt.monitoring). For CI or a throwaway host only: it kills services and cuts
# the network.
#
#   STEP_S=120 scripts/chaos.sh    # seconds between failures (default 120)
#
# Needs .env (passwords, and LANES) and the image built (docker compose build). With two
# lanes (ADR 0017), a failure in one must not stop the other, and then both fail at once.
# Writes out/.
set -euo pipefail

STEP_S=${STEP_S:-120}
OUT=out
LANES=$(sed -n 's/^LANES=\([0-9]*\)$/\1/p' .env | tail -n 1)
LANES=${LANES:-1}
COMPOSE=(docker compose --profile monitoring -f compose.yaml -f docker/chaos.compose.yaml)
captures=(capture) normalizers=(normalizer) groups=(pmrt-normalizer) topics=(pm.raw.v1)
if ((LANES == 2)); then
  COMPOSE+=(--profile lanes)
  captures+=(capture-lane1) normalizers+=(normalizer-lane1)
  groups=(pmrt-normalizer-lane0 pmrt-normalizer-lane1) topics=(pm.raw.v1.lane0 pm.raw.v1.lane1)
fi
last=$((LANES - 1)) # the lane that fails on its own
capture_ports=(9108 9118) normalizer_ports=(9109 9119)
mkdir -p "$OUT" && chmod 777 "$OUT" # capture runs as uid 10001 and writes its summary here

log() { echo "$(date -u +%FT%TZ) $*" | tee -a "$OUT/chaos-events.txt"; }

broker() { # an rpk command inside the broker container
  # shellcheck disable=SC2016 # expanded in the container, which has the variables
  "${COMPOSE[@]}" exec -T redpanda bash -c 'rpk "$@" -X brokers=127.0.0.1:9092 \
    -X user="$KAFKA_SASL_USERNAME" -X pass="$KAFKA_SASL_PASSWORD" -X sasl.mechanism=SCRAM-SHA-256' rpk "$@"
}

wait_caught_up() { # group, timeout in seconds
  local deadline=$((SECONDS + $2)) behind="?"
  while ((SECONDS < deadline)); do
    behind=$(broker group describe "$1" 2>/dev/null | awk '$1 == "TOTAL-LAG" {print $2}' || true)
    if [[ "$behind" == "0" ]]; then log "$1 caught up"; return 0; fi
    sleep 5
  done
  log "$1 still behind after $2 s (lag ${behind:-?})"
  return 1
}

store() { # a query, answered by ClickHouse
  # shellcheck disable=SC2016 # expanded in the container, which has the variables
  "${COMPOSE[@]}" exec -T clickhouse sh -c \
    'exec clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --query "$1"' sh "$1"
}

written() { # a topic: how many messages it has had so far. Fails while the broker doesn't answer
  broker topic describe "$1" -p 2>/dev/null | awk '
    NR == 1 {for (i = 1; i <= NF; i++) if ($i == "HIGH-WATERMARK") column = i}
    NR > 1 && column {n += $column; found = 1}
    END {if (!found) exit 1; print n}'
}

arriving() { # seconds: wait until every lane's messages reach the broker again
  local deadline=$((SECONDS + $1)) topic from now
  for topic in "${topics[@]}"; do
    from=""
    until now=$(written "$topic") && [[ -n "$from" ]] && ((now > from + 20)); do
      ((SECONDS < deadline)) || return 1
      from=${from:-$now}
      sleep 1
    done
  done
}

counted() { # a metrics port and a metric: its value now, or 0
  { curl -fs "127.0.0.1:$1/metrics" || true; } | awk -v m="$2" '$1 == m {n = $2} END {printf "%.0f", n}'
}

streaming() { # wait until every lane's capture gets frames; each port's count starts at 0 with its process
  local deadline=$((SECONDS + $1)) lane
  for ((lane = 0; lane < LANES; lane++)); do
    until (($(counted "${capture_ports[lane]}" pmrt_capture_bytes_total) > 0)); do
      ((SECONDS < deadline)) || return 1
      sleep 1
    done
  done
}

log "start, with $LANES lane(s)"
"${COMPOSE[@]}" up -d --wait --wait-timeout 300 --scale grafana=0 # dashboards aren't needed here
for topic in "${topics[@]}"; do
  log "$topic has $(broker topic describe "$topic" | awk '$1 == "PARTITIONS" {print $2}') partition(s)"
done
streaming 600 || { log "capture never started streaming"; exit 1; }
log "capture streaming in every lane"
started=$(date +%s)

sleep "$STEP_S"; log "kill -9 ${normalizers[last]} (mid-batch), back in 15 s"
before=$(counted "${normalizer_ports[0]}" pmrt_normalizer_records_total)
"${COMPOSE[@]}" kill -s SIGKILL "${normalizers[last]}"; sleep 15
during=$(counted "${normalizer_ports[0]}" pmrt_normalizer_records_total)
"${COMPOSE[@]}" start "${normalizers[last]}"
if ((LANES == 2)); then
  log "lane 0's normalizer processed $((during - before)) records meanwhile"
  ((during > before)) || { log "one lane's failure stopped the other"; exit 1; }
fi

sleep "$STEP_S"
resumed=$("${COMPOSE[@]}" logs --no-color "${normalizers[last]}" 2>&1 |
  grep -Eo 'resumed from the checkpoint.*|starting from the beginning' | tail -n 1 || true)
log "${normalizers[last]} restarted: ${resumed:-no checkpoint line in its log}"
log "kill -9 sink (mid-batch), back in 15 s"
"${COMPOSE[@]}" kill -s SIGKILL sink; sleep 15; "${COMPOSE[@]}" start sink

sleep "$STEP_S"; log "kill -9 ClickHouse, back in 3 minutes"
"${COMPOSE[@]}" kill -s SIGKILL clickhouse; sleep 180; "${COMPOSE[@]}" start clickhouse
log "ClickHouse back"

# Long enough for every lane's TargetDown to fire and reach the phone (a minute down, and up
# to another to notice and group), and early enough in the test for each to resolve there
sleep "$STEP_S"; log "kill -9 ${captures[*]} ${normalizers[*]}: every lane at once, for 150 s"
"${COMPOSE[@]}" kill -s SIGKILL "${captures[@]}" "${normalizers[@]}"; sleep 150
"${COMPOSE[@]}" start "${captures[@]}" "${normalizers[@]}"
streaming "$STEP_S" || log "not every lane streams $STEP_S s after the start"
log "every lane streaming again"

sleep "$STEP_S"; log "capture's network cut for 60 s in lane 0 (Polymarket and the broker both unreachable)"
before=$(counted "${capture_ports[last]}" pmrt_capture_bytes_total)
# Reconnected with its service name, as before the cut: without --alias, "capture" stops
# resolving on the network and Prometheus can't scrape it (the first monitored run found it).
docker network disconnect pmrt_default pmrt-capture-1
cut_from=$(date +%s%3N); sleep 60; cut_to=$(date +%s%3N)
during=$(counted "${capture_ports[last]}" pmrt_capture_bytes_total)
docker network connect --alias capture pmrt_default pmrt-capture-1
log "capture's network back"
if ((LANES == 2)); then
  log "lane 1's capture received $((during - before)) bytes meanwhile"
  ((during > before)) || { log "one lane's failure stopped the other"; exit 1; }
fi

sleep "$STEP_S"; log "kill -9 Redpanda, back in 10 s"
"${COMPOSE[@]}" kill -s SIGKILL redpanda; sleep 10; "${COMPOSE[@]}" start redpanda
log "Redpanda back"; back=$SECONDS
arriving 120 || { log "120 s later a lane's messages still don't arrive"; exit 1; }
log "every lane's messages arrive again $((SECONDS - back)) s later"

# What a power cut leaves behind in the store: ClickHouse had answered, so the sink had committed its
# offsets, but the last rows weren't on the disk yet (ADR 0036). Then it starts as after a restart of the
# server.
sleep "$STEP_S"; log "a power cut: the sink stops, and what ClickHouse got in the last 5 minutes is gone"
"${COMPOSE[@]}" stop sink
since="fromUnixTimestamp64Milli($((($(date +%s) - 300) * 1000)))"
lost=0
for table in tob trades depth_1m books_15m liquidity_1h coverage_1m gaps lifecycle outcomes; do
  lost=$((lost + $(store "SELECT count() FROM pm.$table WHERE _inserted > $since")))
  store "ALTER TABLE pm.$table DELETE WHERE _inserted > $since SETTINGS mutations_sync = 1"
done
log "$lost rows gone"
((lost > 0)) || { log "there was nothing to lose"; exit 1; }
BOOT_ID=after-the-power-cut "${COMPOSE[@]}" up -d --no-deps sink
deadline=$((SECONDS + 120))
until back=$("${COMPOSE[@]}" logs --no-color --no-log-prefix sink 2>&1 | grep -Eo 'the server has restarted.*'); do
  ((SECONDS < deadline)) || { log "the sink didn't go back"; exit 1; }
  sleep 1
done
log "sink back: $back"

sleep "$STEP_S"; log "tell capture which markets the store has no result for, as every deploy does"
infra/vm/missing-results.sh
log "kill -9 ${captures[*]}, back in 10 s (every connection reconnects: a snapshot storm)"
killed=$SECONDS
"${COMPOSE[@]}" kill -s SIGKILL "${captures[@]}"; sleep 10; "${COMPOSE[@]}" start "${captures[@]}"
# How long until frames flow again: a restart reconnects from the saved market list
# instead of listing ~16,000 markets first (that took ~2 minutes per connection).
streaming "$STEP_S" || log "not every lane streams $STEP_S s after the start"
how=$("${COMPOSE[@]}" logs --no-color "${captures[@]}" 2>&1 | grep -Eo 'reconnecting from the saved universe[^;]*' | tail -n 1 || true)
log "every lane streaming again $((SECONDS - killed)) s after the kill (${how:-listed the markets first})"
sleep $((STEP_S > SECONDS - killed ? STEP_S - (SECONDS - killed) : 0))
for service in "${captures[@]}"; do # it takes the list with its next listing, which comes right after a start
  while "${COMPOSE[@]}" exec -T "$service" test -e /var/lib/pmrt/missing-results.json; do
    ((SECONDS - killed < 420)) || { log "$service didn't take the list of missing results"; exit 1; }
    sleep 5
  done
done
log "every lane took the list of missing results"

log "check the monitoring while everything runs (targets, metrics, recording rules)"
uv run python -m pmrt.monitoring metrics --out "$OUT/monitoring-metrics.json" >/dev/null ||
  log "monitoring check failed (see monitoring-metrics.json)"
ended=$(date +%s)
printf '{"start": %s, "end": %s, "cut_ms": [%s, %s]}\n' "$started" "$ended" "$cut_from" "$cut_to" \
  >"$OUT/chaos-times.json"
"${COMPOSE[@]}" logs --no-color --no-log-prefix check >"$OUT/heartbeats.txt" # what the outside check heard

log "stop capture (graceful), then drain"
"${COMPOSE[@]}" stop "${captures[@]}"
for ((lane = 0; lane < LANES; lane++)); do
  wait_caught_up "${groups[lane]}" 1200
  dropped=$(counted "${normalizer_ports[lane]}" pmrt_normalizer_books_evicted_total)
  log "${normalizers[lane]} dropped $dropped books since its restart (tokens capture unsubscribed, or moved)"
done
"${COMPOSE[@]}" stop "${normalizers[@]}" # they write the rows still open, then commit
log "normalizers stopped"
wait_caught_up pmrt-sink 900
"${COMPOSE[@]}" stop sink
log "sink stopped; drained"
