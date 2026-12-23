#!/usr/bin/env bash
# Backups end to end, against the ClickHouse that's running and an S3 stand-in. For CI or a
# throwaway host only: it destroys the database.
#
#   scripts/backup_test.sh
#
# A full backup and a daily one, the restore drill as the server runs it, then the disk is
# lost: an empty server must refuse to replace the backups, and a restore must bring every
# row back. Needs .env, the image built, and the tables (the sink makes them when it starts).
set -euo pipefail
cd "$(dirname "$0")/.."

COMPOSE=(docker compose -f compose.yaml -f docker/s3.compose.yaml)
if ! grep -q "^BACKUP_S3_URL=" .env; then
  {
    echo "BACKUP_S3_URL=http://s3:7070/backups"
    echo "BACKUP_S3_REGION=us-test-005"
    echo "BACKUP_S3_KEY_ID=$(openssl rand -hex 10)"
    echo "BACKUP_S3_SECRET=$(openssl rand -hex 20)"
  } >>.env
fi

say() { printf '\n== %s\n' "$*"; }
backup() { "${COMPOSE[@]}" run --rm --no-deps -T backup pmrt.backup "$@"; }
python() { "${COMPOSE[@]}" run --rm --no-deps -T --entrypoint python backup -c "$1"; } # with backup's settings
sql() { # one statement
  # shellcheck disable=SC2016 # the container's own shell fills these in
  "${COMPOSE[@]}" exec -T clickhouse sh -c \
    'exec clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD"' <<<"$1"
}
refuse() { # what it must say, then the command, which must fail
  local want=$1 said
  shift
  if said=$("$@"); then echo "$said"; echo "::error::that should have failed"; exit 1; fi
  echo "$said"
  grep -qF "$want" <<<"$said" || { echo "::error::it didn't say: $want"; exit 1; }
}

"${COMPOSE[@]}" up -d --wait --wait-timeout 180 s3 clickhouse
python 'if True:
  from pmrt.backup import connect
  store = connect().store
  store.s3.put_bucket_versioning(Bucket=store.bucket, VersioningConfiguration={"Status": "Enabled"})'
say "A full backup"
backup now
say "More rows, then a daily one"
sql "INSERT INTO pm.trades (id, market, asset_id, ts, price, size, side)
     SELECT leftPad(toString(number), 32, '0'), 'test', toString(number % 50), 1790000000000 + number, 5, number, 'BUY'
     FROM numbers(100000)"
backup now
say "What ClickHouse keeps on its disk"
"${COMPOSE[@]}" exec -T clickhouse sh -c 'cd /var/lib/clickhouse/backups && du -sh *'
say "The restore drill, as the server runs it"
infra/vm/restore-drill.sh

say "The disk is lost, and the tables are new and empty"
"${COMPOSE[@]}" rm -fsv clickhouse backup
docker volume rm pmrt_clickhouse-data
"${COMPOSE[@]}" up -d --wait --wait-timeout 180 clickhouse
python 'if True:
  from pmrt.backup import connect
  from pmrt.sink.clickhouse import apply_schema
  apply_schema(connect().clickhouse)'
say "Its backups must not push out the good ones"
refuse "Restore first" backup now
say "The restore"
restored=$(backup restore)
echo "$restored"
grep -qF "Every table is the same as when it was backed up." <<<"$restored"
say "And the next backup builds on what was restored"
backup now
say "A new full one, and the older ones are gone with every version of their files"
backup now --full
python 'if True:
  from pmrt.backup import connect
  store = connect().store
  pages = store.s3.get_paginator("list_object_versions").paginate(Bucket=store.bucket)
  left = [found["Key"] for page in pages for found in page.get("Versions", []) + page.get("DeleteMarkers", [])]
  [backup] = store.backups()
  strangers = [key for key in left if not key.startswith(backup.name)]
  print(f"{len(left)} files in the bucket, {len(strangers)} of them from older backups")
  assert len(left) == len(list(store._keys())) and not strangers'
