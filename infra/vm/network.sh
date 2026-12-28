#!/usr/bin/env bash
# Let every CPU take packets. The server's network card has one queue, so one CPU handled every
# packet, and when it was busy its line overflowed (ADR 0031). Now that CPU only hands them out:
# each connection goes to one of all CPUs, always the same, and their lines are longer.
# harden.sh and every deploy run this, and it changes only what isn't so yet.
#
#   network.sh         # now, and after every restart
#   network.sh undo    # the way Ubuntu comes
set -euo pipefail

SYSCTL=/etc/sysctl.d/60-pmrt-network.conf
UNIT=/etc/systemd/system/pmrt-network.service
WAITING=net.core.netdev_max_backlog # packets that can wait for each CPU
UBUNTU=1000
OURS=10000

main() {
  local card queues mask
  card=$(ip -o route show default | sed -n '1s/.* dev \([^ ]*\).*/\1/p')
  queues=/sys/class/net/$card/queues

  if [[ ${1:-} == undo ]]; then
    sudo systemctl disable --now pmrt-network.service >/dev/null 2>&1 || true
    sudo rm -f "$UNIT" "$SYSCTL"
    sudo systemctl daemon-reload
    sudo sysctl -q -w "$WAITING=$UBUNTU"
    sudo sh -c "for queue in $queues/rx-*; do echo 0 >\"\$queue/rps_cpus\"; done"
    echo "One CPU per queue of the network card handles its packets again."
    return
  fi

  if [[ $(cat "$SYSCTL" 2>/dev/null) != "$WAITING = $OURS" ]]; then
    echo "$WAITING = $OURS" | sudo tee "$SYSCTL" >/dev/null
  fi
  sudo sysctl -q -p "$SYSCTL"

  mask=$(printf '%x' $(((1 << $(nproc)) - 1))) # a bit for each CPU

  local unit
  unit="[Unit]
Description=Let every CPU take packets (/opt/pmrt/infra/vm/network.sh)
Wants=network-online.target
After=network-online.target

[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/bin/sh -c 'for queue in $queues/rx-*; do echo $mask >\"\$\$queue/rps_cpus\"; done'

[Install]
WantedBy=multi-user.target"
  if [[ $(cat "$UNIT" 2>/dev/null) != "$unit" ]]; then
    echo "$unit" | sudo tee "$UNIT" >/dev/null
    sudo systemctl daemon-reload
  fi
  sudo systemctl enable pmrt-network.service >/dev/null 2>&1
  sudo systemctl restart pmrt-network.service
  echo "Packets go to all $(nproc) CPUs, and up to $OURS can wait for each."
}

main "$@"
