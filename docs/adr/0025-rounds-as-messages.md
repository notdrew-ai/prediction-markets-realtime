# 0025. What capture reads together travels as one message

- **Status:** accepted; changes how [ADR 0007](0007-raw-topic.md)'s records travel, not the records.
  How much a message holds, and when it leaves: [ADR 0027](0027-five-on-the-way.md)
- **Date:** 2026-12-23

## Context
On its first evening the server's normalizers used 0.6 of a core each, at 9,832 frames a second,
and their p99 delay was 3.3 and 3.4 s
([measured](../../measurements/2026-12-22-host-evening.json)). A Friday evening had up to 16,400
([50433597593](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/50433597593)).
Going by how CPU grew with the load over the first night
([51373874049](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51373874049)),
that takes each of them up to 0.8 of a core, which leaves little for the bursts that put them behind.

A good part of the CPU, in capture as in the normalizer, handled messages, not frames. Every frame
was a Kafka message with four headers: made in capture, queued and tracked by its Kafka client, and
turned into an object again in the normalizer.

## Decision
- **One message holds a round:** everything capture read together in 10 ms
  ([ADR 0021](0021-reading-in-rounds.md)), in the order it was read. At 5,000 frames a second that's
  50 of them, or more.
- **The records stay what they were:** a frame's bytes as received, its connection, session, number
  and receive time. So the loss check still counts every frame, and trades keep their ids.
- **The format** is a list of the round's sessions, 23 bytes for each record, then the payloads. It's
  `pack` and `read` in `pmrt.capture.frames`, used by the normalizer and every check.
- **A round over 1 MB leaves at once.** After a reconnect one snapshot can be 905 KB, and the broker
  takes messages up to 4 MB.

CPU per frame, a message for each frame against a message for each round, on the same machine
([51369426294](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51369426294),
[summary](../../measurements/2026-12-23-rounds-cpu.json)):

| CPU per frame | Before | After | |
| --- | --- | --- | --- |
| Capture, 4,500 a second | 15.0 µs | 10.8 µs | −28% |
| Capture, 9,000 a second | 12.0 µs | 7.9 µs | −34% |
| Normalizer, 4,500 a second | 17.3 µs | 13.5 µs | −22% |
| Normalizer, 9,000 a second | 16.6 µs | 12.7 µs | −23% |

The server's first two evenings had the same load, 9,832 and 9,846 frames a second. The first was
before this ([51250535681](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51250535681)),
the second after it, with [ADR 0026](0026-commit-when-delivered.md) and
[ADR 0027](0027-five-on-the-way.md) in place as well
([51505531341](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51505531341),
[saved](../../measurements/2026-12-23-host-evening.json)). The two captures went from 0.54 and 0.50 of
a core to 0.43 and 0.44, and the whole server from 2.6 cores to 2.2. The normalizers stayed at 0.6 each.

## Alternatives
- **A third lane:** the same cost per frame, on a server whose total CPU is the limit.
- **A faster server:** Contabo's Performance line costs about twice as much. It stays the fallback
  ([ADR 0016](0016-paid-vps.md)).
- **A JSON array of frames:** it only holds valid JSON, and the raw topic keeps whatever came in, so
  that a bad frame can be looked at.
- **Protobuf or Arrow:** a dependency and a schema, for five fields that don't change.
- **A longer pause between reads:** it saves less, and every frame waits longer.

## Consequences
- `rpk topic consume` shows bytes, not JSON. `pmrt.capture.frames.read` takes a message apart.
- Kafka's own numbers for the raw topic (offsets, consumer lag) count rounds now. The platform's
  metrics and checks still count frames.
- The normalizer also reads a message that holds one record, as they were before: the broker keeps
  six hours of them when this is deployed.
- Rolling back past this: the older normalizer can't read rounds. The ones written in the seconds
  around the rollback go to the dead-letter topic, and capture's restart brings a new snapshot of
  every book, as any restart does.
