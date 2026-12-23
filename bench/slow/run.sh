#!/usr/bin/env bash
# How soon rows and frames are in the broker, and what it costs, when the broker answers each
# request after so many ms (librdkafka's own mock broker). Before and after, on one machine.
#   bench/slow/run.sh capture|normalizer <dir with the code before> <dir with it after>
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
part=$1 before=$2 after=$3
mkdir -p /tmp/bench/slow
echo "CPU: $(lscpu | sed -n 's/^Model name: *//p') x $(nproc)"
"$after/.venv/bin/python" "$here/../norm_data.py" 7900 820000

normalizer() { # label, code, answers after ms, and in the environment ONE=1 for a single producer
  rm -f /tmp/bench/slow/{raw,out,shift}
  "$2/.venv/bin/python" "$here/feeder.py" 4500 "$3" "$2/src" >/dev/null 2>&1 &
  local feeder=$!
  for _ in $(seq 120); do [ -s /tmp/bench/slow/shift ] && break; sleep 0.5; done
  sleep 1
  echo "$1  answers after $3 ms: $("$2/.venv/bin/python" "$here/normalizer.py" "$2/src" 120 2>&1 | grep -v threads: | tail -n 1)"
  kill "$feeder" 2>/dev/null || true; wait "$feeder" 2>/dev/null || true
}
for round in 1 2; do
  echo "== round $round"
  if [ "$part" = capture ]; then
    for rate in 4500 9000; do for ms in 5 60 200 500; do for code in "$before" "$after"; do
      "$code/.venv/bin/python" "$here/capture.py" "$code/src" "$ms" "$rate" 25 2>&1 | tail -n 1
    done; done; done
  else
    for ms in 60 500; do
      normalizer "before           " "$before" "$ms"
      ONE=1 normalizer "after, 1 producer" "$after" "$ms"
      normalizer "after            " "$after" "$ms"
    done
  fi
done
