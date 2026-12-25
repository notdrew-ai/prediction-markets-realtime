#!/usr/bin/env bash
# Security updates install themselves every day, and when one takes effect only after a
# restart, the server restarts itself at the next 8:20 in the morning in Texas: if it doesn't
# come back, the phone rings while someone is awake (ADR 0023). harden.sh and every deploy
# run this, and it changes only what isn't so yet.
set -euo pipefail

SETTINGS=/etc/apt/apt.conf.d/60pmrt # read after Ubuntu's own 50unattended-upgrades
MORNING='TZ="America/Chicago" 08:20'

main() {
  if ! dpkg -s unattended-upgrades >/dev/null 2>&1; then
    sudo DEBIAN_FRONTEND=noninteractive apt-get -q -o DPkg::Lock::Timeout=600 install -y unattended-upgrades
  fi
  if [[ $(apt-config shell on APT::Periodic::Unattended-Upgrade) != "on='1'" ]]; then
    printf 'APT::Periodic::Update-Package-Lists "1";\nAPT::Periodic::Unattended-Upgrade "1";\n' |
      sudo tee /etc/apt/apt.conf.d/20auto-upgrades >/dev/null
  fi
  if ! grep -q 'Allowed-Origins::.*-security' <<<"$(apt-config dump Unattended-Upgrade)"; then
    echo "Security updates aren't among what unattended-upgrades installs: check"
    echo "/etc/apt/apt.conf.d/50unattended-upgrades"
    exit 1
  fi

  local at settings
  at=$(date -d "$MORNING" +%H:%M) # in the server's own time zone, as shutdown reads it
  settings=$(printf 'Unattended-Upgrade::%s "%s";\n' Automatic-Reboot true Automatic-Reboot-Time "$at")
  if [[ $(cat "$SETTINGS" 2>/dev/null) != "$settings" ]]; then
    sudo tee "$SETTINGS" <<<"$settings" >/dev/null
  fi

  sudo systemctl enable --now apt-daily-upgrade.timer >/dev/null 2>&1
  echo "Security updates install themselves, every day. If one needs a restart, the server" \
    "restarts at $(date -u -d "$MORNING" +%H:%M) UTC."
}

main
