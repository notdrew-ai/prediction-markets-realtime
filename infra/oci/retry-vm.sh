#!/usr/bin/env bash
# Retry create-vm.sh until Oracle has Always Free A1 capacity in the home region.
# Each round tries the full size (2 OCPUs / 12 GB), then half size (1 / 6),
# then waits 2 minutes. Details of every attempt go to ~/create-vm.log.
# Cloud Shell closes after 60 minutes without input, so run it while you're
# around; run it again to pick up where it left off.
for round in $(seq 1 100); do
  for size in "2 12" "1 6"; do
    read -r ocpus memory <<<"$size"
    echo "$(date -u +%FT%TZ) round $round: trying $ocpus OCPU / $memory GB"
    if OCPUS=$ocpus MEMORY_GB=$memory bash ~/create-vm.sh >>~/create-vm.log 2>&1; then
      echo "$(date -u +%FT%TZ) created:"
      tail -n 3 ~/create-vm.log
      exit 0
    fi
  done
  sleep 120
done
echo "No capacity after 100 rounds."
exit 1
