#!/usr/bin/env bash
# The broker starts after a kill -9 with a long log behind it, on a slow disk, so that its partitions need
# a while to catch up, and a new producer is already sending to each
set -uo pipefail
set -a; source ./.env; set +a
docker compose up -d --wait --wait-timeout 300 redpanda
uv run python scratch/race.py "$1" fill
docker compose exec -T redpanda du -sh /var/lib/redpanda/data | tail -1
part=$(findmnt -no SOURCE -T /var/lib/docker/volumes | sed 's/\[.*//'); lsblk -o NAME,PKNAME,SIZE,MOUNTPOINTS
[ "$part" = /dev/root ] && part=$(findmnt -no SOURCE / --real | sed 's/\[.*//'); [ -b "$part" ] || part=/dev/$(lsblk -rno NAME,MOUNTPOINTS | awk '$2 == "/" {print $1}')
disk=/dev/$(lsblk -no PKNAME "$part" | head -1); echo "disk $disk"
for rate in ${RATES:-400 200 120 80 50 30}; do
  echo "== $rate MB a second"
  printf 'services:\n  redpanda:\n    blkio_config:\n      device_read_bps:\n        - path: %s\n          rate: %smb\n' "$disk" "$rate" > scratch/slow.yaml
  docker compose -f compose.yaml -f scratch/slow.yaml up -d --wait --wait-timeout 600 redpanda 2>&1 | tail -1
  since=$(date -u +%FT%TZ)
  timeout 1500 uv run python scratch/race.py "$1" starts
  docker logs --since "$since" pmrt-redpanda-1 2>&1 | grep -E "sync timeout" | grep -oE "\{kafka/[a-z]*" | sort | uniq -c
  docker logs --since "$since" pmrt-redpanda-1 2>&1 | grep -oE "Accepting batch.*first_seq: [0-9]+" | grep -oE "first_seq: [0-9]+" | sort | uniq -c
done
true
