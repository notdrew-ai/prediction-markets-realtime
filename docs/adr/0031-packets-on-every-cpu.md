# ADR 0031: Let every CPU take packets

- **Status:** Accepted (2026-12-28)
- **Decision:** The kernel hands incoming packets to all six CPUs, each connection always to the same one, and up to 10,000 packets can wait for each CPU instead of 1,000 ([`network.sh`](../../infra/vm/network.sh)).

## Context

- On busy evenings many updates reach the server late, because packets before them are missing and TCP waits until they've been sent again (ADR 0022). On Saturday evening 7.5% of the packets came after such a hole, and a fifth of the updates over a second late ([52180230515](../../measurements/runs/52180230515.md)).
- ADR 0016 blamed the provider's machine, since the server gets less CPU time on evenings. But nothing had shown where the packets go missing. `profile network` does ([52194769058](../../measurements/runs/52194769058.md), 34 hours after the last start):
  - The virtual network card has **one** queue. Whatever it receives is handled by one CPU: 1.84 billion steps there, about 0.09 billion on each of the other five. That CPU runs the platform's own programs too, and the provider takes it away like any other.
  - **153,151 packets were dropped in that CPU's queue**, which holds 1,000. No other CPU dropped one. The kernel stopped that CPU's round 4.8 million times with packets left over.
  - TCP dropped none, and the card counts none, but it can't: what doesn't fit into its 1,024 places while its CPU is busy is dropped by the provider's side, without a trace here.
- One dropped packet holds up everything behind it on its connection, for as long as the round trip and longer if a whole burst is gone.

## Options

- **Hand packets to every CPU** (receive packet steering, in the kernel for this case). The CPU behind the card only passes them on, so it empties the card sooner. A connection stays on one CPU, so its packets stay in order. Free, takes effect at once, and can be undone at once.
- **More queues on the card:** the provider decides that, and it gives one.
- **Capture on the host's own network,** without Docker's bridge: fewer steps for each packet, but still one CPU for all of them, and capture's ports would no longer be Docker's to close.
- **More connections with fewer markets each:** a missing packet would hold up less. It doesn't make them go missing less often, so it comes after this.
- **A server with CPUs of its own:** costs several times as much a month. Only if this isn't enough.

## Consequences

- Every deploy sets it, and a small systemd unit does after a restart. `bash infra/vm/network.sh undo` on the server puts back what Ubuntu comes with.
- Handing packets over costs a little CPU time. With about 2 of 6 cores in use there's room.
- node-exporter counts the packets the kernel drops (`node_softnet_dropped_total`), so the next look back doesn't depend on counters that start again with the server.
- Whether it was enough is measured on the evenings after it, against the ones before: the share of packets after a hole, and the updates that come late.
