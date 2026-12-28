#!/usr/bin/env bash
# Lose fewer packets (ADR 0031). The server's network card has one queue, so one CPU takes in
# every packet, and what arrives while that CPU is busy or taken away by the provider is lost
# once the card is full. So the last CPU does nothing but take packets in and hand them out: the
# platform's containers run on the others, and those also do the rest of the work on a packet,
# each connection's on the same one. harden.sh and every deploy run this.
#
#   network.sh         # now, and after every restart
#   network.sh undo    # the way Ubuntu comes
set -euo pipefail

DIR=/opt/pmrt
SYSCTL=/etc/sysctl.d/60-pmrt-network.conf
UNIT=/etc/systemd/system/pmrt-network.service
WAITING=net.core.netdev_max_backlog # packets that can wait for each CPU
UBUNTU=1000
OURS=10000
CPUS=$(nproc --all)

card() { ip -o route show default | sed -n '1s/.* dev \([^ ]*\).*/\1/p'; }

interrupt() { # the one that says "packets are here", if the card has a single queue; else nothing
  local queues device
  queues=("/sys/class/net/$(card)/queues/"rx-*)
  ((${#queues[@]} == 1 && CPUS >= 4)) || return 0
  device=$(basename "$(readlink -f "/sys/class/net/$(card)/device")")
  awk -v name="$device-input.0" '$NF == name {sub(":", "", $1); print $1}' /proc/interrupts
}

hand_out() { # as root: which CPU takes packets in, and which ones it hands them to (in bits)
  local irq=$1 to=$2 queue
  [[ -z $irq ]] || echo $((CPUS - 1)) >"/proc/irq/$irq/smp_affinity_list"
  for queue in "/sys/class/net/$(card)/queues/"rx-*; do
    printf '%x\n' "$to" >"$queue/rps_cpus"
  done
}

now() { # as root, also after a restart (the unit)
  local irq all=$(((1 << CPUS) - 1))
  irq=$(interrupt)
  if [[ -n $irq ]]; then hand_out "$irq" $((all & ~(1 << (CPUS - 1)))); else hand_out "" "$all"; fi
}

run_containers_on() { # these CPUs, at once and for good
  local -a containers
  mapfile -t containers < <(cd "$DIR" && docker compose --profile monitoring --profile lanes ps -q)
  ((${#containers[@]} == 0)) || docker update --cpuset-cpus "$1" "${containers[@]}" >/dev/null
}

install() {
  local unit
  if [[ $(cat "$SYSCTL" 2>/dev/null) != "$WAITING = $OURS" ]]; then
    echo "$WAITING = $OURS" | sudo tee "$SYSCTL" >/dev/null
  fi
  sudo sysctl -q -p "$SYSCTL"
  unit="[Unit]
Description=Lose fewer packets (ADR 0031 in $DIR/docs/adr)
Wants=network-online.target
After=network-online.target

[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/bin/bash $DIR/infra/vm/network.sh now

[Install]
WantedBy=multi-user.target"
  if [[ $(cat "$UNIT" 2>/dev/null) != "$unit" ]]; then
    echo "$unit" | sudo tee "$UNIT" >/dev/null
    sudo systemctl daemon-reload
  fi
  sudo systemctl enable pmrt-network.service >/dev/null 2>&1

  if [[ -n $(interrupt) ]]; then
    sudo systemctl disable --now irqbalance.service >/dev/null 2>&1 || true # would move it again
    sudo systemctl restart pmrt-network.service
    run_containers_on "0-$((CPUS - 2))"
    echo "CPU $((CPUS - 1)) only takes packets in. The other $((CPUS - 1)) do everything else."
  else
    sudo systemctl restart pmrt-network.service
    echo "Packets go to all $CPUS CPUs. Up to $OURS can wait for each."
  fi
}

undo() {
  sudo systemctl disable --now pmrt-network.service >/dev/null 2>&1 || true
  sudo rm -f "$UNIT" "$SYSCTL"
  sudo systemctl daemon-reload
  sudo sysctl -q -w "$WAITING=$UBUNTU"
  sudo bash "$DIR/infra/vm/network.sh" back
  sudo systemctl enable --now irqbalance.service >/dev/null 2>&1 || true
  if [[ -n $(interrupt) ]]; then run_containers_on "0-$((CPUS - 1))"; fi
  echo "The network card's packets are handled the way Ubuntu comes again."
}

case ${1:-} in
  "") install ;;
  undo) undo ;;
  now) now ;;
  back) # as root, for undo: any CPU may take packets in, and it does all the work on them
    irq=$(interrupt)
    [[ -z $irq ]] || echo "0-$((CPUS - 1))" >"/proc/irq/$irq/smp_affinity_list"
    hand_out "" 0
    ;;
  *) echo "Usage: network.sh [undo]"; exit 2 ;;
esac
