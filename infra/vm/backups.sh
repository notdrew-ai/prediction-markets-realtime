#!/usr/bin/env bash
# Where backups go (ADR 0024): asks for a Backblaze B2 key that opens one bucket
# (infra/README.md, "Backups"), tries it, learns the bucket and its address from the key
# itself, saves it all in /opt/pmrt/.env, and starts the first backup. The key works as a
# password, so it's never shown. From your PC, with -t so it can ask:
#
#   ssh -t -i ~/.ssh/pmrt_vps pmrt@<server-ip> bash /opt/pmrt/infra/vm/backups.sh
#
# For another S3-compatible service, put the four BACKUP_S3_ settings in .env by hand.
set -euo pipefail

DIR=/opt/pmrt
B2=${B2:-https://api.backblazeb2.com}
# shellcheck source=infra/vm/settings.sh
source "$DIR/infra/vm/settings.sh"

ask_for() { # what it is, the pattern it must match: sets $pasted
  for _ in 1 2 3; do
    read -rsp "Paste the $1, then press Enter (it stays hidden): " pasted
    echo
    if [[ $pasted =~ $2 ]]; then
      return
    elif [[ -z $pasted ]]; then
      echo "Nothing arrived. In PowerShell, a right-click pastes."
    else
      echo "Got ${#pasted} characters, but that isn't the $1."
    fi
  done
  echo "Nothing was changed. Run this again when you have the $1."
  exit 1
}

main() {
  [[ $(id -un) == $(stat -c %U /opt/pmrt) ]] || { echo "Run this as $(stat -c %U /opt/pmrt)."; exit 1; }
  [[ -f $DIR/.env ]] || { echo "No $DIR/.env: run setup.sh first."; exit 1; }
  [[ -t 0 ]] || { echo "There's no terminal to ask in: run this with ssh -t."; exit 1; }
  local pasted id key answer bucket address missing
  ask_for keyID '^[0-9a-zA-Z]{12,64}$'
  id=$pasted
  ask_for applicationKey '^[A-Za-z0-9+/=_-]{20,128}$'
  key=$pasted

  # curl gets the key on standard input: a command's arguments show up in `ps`
  if ! answer=$(printf 'user = "%s:%s"\nurl = "%s/b2api/v4/b2_authorize_account"\n' "$id" "$key" "$B2" |
    curl -fsS -m 20 --config - 2>/dev/null); then
    echo "Backblaze didn't accept that key. Nothing was changed."
    exit 1
  fi
  bucket=$(jq -r '.apiInfo.storageApi.allowed.buckets // [] | if length == 1 then .[0].name // "" else "" end' <<<"$answer")
  address=$(jq -r '.apiInfo.storageApi.s3ApiUrl' <<<"$answer")
  missing=$(jq -r '["listFiles", "readFiles", "writeFiles", "deleteFiles"]
    - .apiInfo.storageApi.allowed.capabilities | join(", ")' <<<"$answer")
  if [[ -z $bucket ]]; then
    echo "That key isn't for one bucket. Make one under Application Keys that opens only the backups' bucket."
    exit 1
  fi
  if [[ -n $missing ]]; then
    echo "That key can't do everything a backup needs ($missing). Make one with Read and Write access."
    exit 1
  fi
  save BACKUP_S3_URL "$address/$bucket"
  save BACKUP_S3_REGION "$(sed -E 's#^https?://s3\.([^.]+)\..*#\1#' <<<"$address")"
  save BACKUP_S3_KEY_ID "$id"
  save BACKUP_S3_SECRET "$key"
  echo "Saved. The key opens the bucket $bucket, and nothing else."
  cd "$DIR"
  docker compose up -d backup
  echo "The first backup has started. In some minutes, status in the Server workflow says how old it is."
}

main "$@"
