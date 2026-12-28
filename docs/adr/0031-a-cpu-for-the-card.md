# ADR 0031: Give the network card a CPU of its own

- **Status:** Accepted (2026-12-28)
- **Decision:** The last of the server's six CPUs does nothing but take packets in and hand them out. The platform's containers run on the other five, which also do the rest of the work on a packet, each connection's always on the same one. Up to 10,000 packets can wait for each CPU instead of 1,000 ([`network.sh`](../../infra/vm/network.sh)).

## Context

- On busy evenings many updates reach the server late, because packets before them are missing and TCP waits until they've been sent again (ADR 0022). On Saturday evening 7.5% of the packets came after such a hole, and a fifth of the updates over a second late ([52180230515](../../measurements/runs/52180230515.md)).
- ADR 0016 blamed the provider's machine, since the server gets less CPU time on evenings. But nothing had shown where the packets go missing. `profile network` does ([52194769058](../../measurements/runs/52194769058.md), 34 hours after the last start):
  - The virtual network card has **one** queue, so one CPU handled whatever it received: 1.84 billion steps there, about 0.09 billion on each of the other five.
  - 153,151 packets were dropped in that CPU's own queue, which held 1,000. No other CPU dropped one.
  - TCP dropped none, and the card counts none, but it can't: what doesn't fit into its 1,024 places before that CPU empties it is dropped on the provider's side, without a trace here.
- That CPU also ran the platform's programs. The provider shares its CPUs between customers: on Saturday evening the server got 3.4 of its 6 on average. A CPU that's busy when its turn ends waits for the next one, and the card fills up meanwhile. In the minute with the least CPU time, 2.2 cores, 18.6% of the packets came after a hole, the most of that evening, and it was the same on Friday.

## Two steps

1. **Hand packets to every CPU** (receive packet steering) with room for 10,000 to wait. It worked as meant: every CPU does a share, and nothing is dropped in a queue any more. But as many packets came after a hole as before: 2.2 and 3.1% in the two lanes, against 2.8 and 2.8% half an hour earlier ([52198707710](../../measurements/runs/52198707710.md)). So most are lost before the kernel sees them, in the card.
2. **Keep the CPU behind the card free**, so it's there when packets are. It has little to do, and a CPU that's mostly idle gets its turn sooner. The platform needs about 2 cores, so the other five are enough.

## Options for more

- **More queues on the card:** the provider decides that, and it gives one.
- **More connections with fewer markets each:** a missing packet would hold up less. It doesn't make them go missing less often.
- **A server with CPUs of its own:** costs several times as much a month. Only if this isn't enough.

## Consequences

- Every deploy sets it, at once and without restarting anything, and a small systemd unit does after a restart. `bash infra/vm/network.sh undo` on the server puts back what Ubuntu comes with. A card with several queues, or a server with fewer than four CPUs, only gets the first step.
- Everything else has five CPUs instead of six. Whether that slows the normalizers down is part of the measurement.
- node-exporter counts the packets the kernel drops (`node_softnet_dropped_total`), so the next look back doesn't depend on counters that start again with the server.
- Whether it's enough is measured on the evenings after it, against the ones before: the share of packets after a hole, the updates that come late, and how far behind the normalizers are.
