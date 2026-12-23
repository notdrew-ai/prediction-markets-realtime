# 0025. What capture reads together travels as one message

- **Status:** accepted; changes how [ADR 0007](0007-raw-topic.md)'s records travel, not the records
- **Date:** 2026-12-23

## Context
On its first evening the server needed 102 to 110 µs of CPU a frame in capture and 113 to 128 in
the normalizer, at 9,832 frames a second
([measured](../../measurements/2026-12-22-host-evening.json)). A Thursday evening averaged 16,790
([measured](../../measurements/2026-12-17-evening-300min.json)). At the same cost per frame, that
takes each normalizer a whole core, and the server about all the CPU it's given.

A good part of that CPU handled messages, not frames. Every frame was a Kafka message with four
headers: made in capture, queued and tracked by its Kafka client, and turned into an object again
in the normalizer.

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
