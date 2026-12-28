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

## What it brought

Half hours from 2026-12-26 19:30 to 12-28 14:00 UTC, without the one in which the second step was switched on, sorted by the CPU time the provider gave ([before](../../measurements/runs/52202999264.md), [after](../../measurements/runs/52312899497.md)):

| CPU time given, cores | Before the second step: half hours, packets after a hole, normalizers behind (p99) | After it |
| --- | --- | --- |
| 3.0 to 3.4 | 8, 8.3%, 1.8 s | none yet |
| 3.5 to 3.8 | 7, 5.1%, 1.2 s | 2, 5.9%, 1.4 s |
| 3.9 to 4.2 | 20, 2.6%, 0.9 s | 1, 2.4%, 1.0 s |
| 4.3 to 4.6 | 24, 1.9%, 0.8 s | 5, 1.3%, 0.9 s |
| 4.7 to 5.0 | 1, 1.0%, 0.6 s | 7, 1.0%, 0.7 s |
| 5.1 and more | none | 9, 0.3%, 0.5 s |

- The kernel hasn't dropped a packet since the first step, after 153,973 in the 34 hours before.
- The second step helps a little at most: fewer holes when the machine is fairly quiet, no fewer when it's busy. It stays, because it costs nothing and nothing got slower.
- **How many packets go missing follows the CPU time the provider gives, not the load.** At 3.0 to 3.4 cores it's four times as many as at 4.3 to 4.6, with no more frames a second. So they're lost on the provider's side, before this server can take them in, and no setting here reaches that.

## Options for more

- **Spread the markets by how busy they are.** Connections get about the same number of markets, however busy those are. On Sunday evening the busiest five of 73 connections carried 2,738 of 8,970 frames a second ([52202999264](../../measurements/runs/52202999264.md)), and a missing packet on one of them holds up the most. With the load spread evenly, as many packets would go missing, but fewer updates would wait for them. This is the next step if late updates ever matter. They don't for the question this data is for, which compares prices a week before a match.
- **More queues on the card:** the provider decides that, and it gives one.
- **A server with CPUs of its own:** costs several times as much a month.

## Consequences

- Every deploy sets it, at once and without restarting anything, and a small systemd unit does after a restart. `bash infra/vm/network.sh undo` on the server puts back what Ubuntu comes with. A card with several queues, or a server with fewer than four CPUs, only gets the first step.
- Everything else has five CPUs instead of six. That hasn't slowed the normalizers down.
- node-exporter counts the packets the kernel drops (`node_softnet_dropped_total`), so the next look back doesn't depend on counters that start again with the server.
- `profile network` ends with a row for each half hour, so an evening can be compared with the one before.
