# shellcheck shell=bash
# /opt/pmrt/.env, for the scripts that ask for a setting (alerts.sh, backups.sh): they source this.

setting() { sed -n "s/^$1=//p" "$DIR/.env" | tail -n 1; }

save() { # setting, value: replaces its line in .env, which only its owner can read
  local new
  new=$(umask 077 && mktemp "$DIR/.env.XXXXXX")
  { grep -v "^$1=" "$DIR/.env" || true; printf '%s=%s\n' "$1" "$2"; } >"$new"
  mv "$new" "$DIR/.env"
}
