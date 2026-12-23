# 0021. Capture reads its connections together, every 10 ms

- **Status:** accepted
- **Date:** 2026-12-23

## Context
Capture parses nothing: it stamps each frame, numbers it and hands it to the broker. Yet on the
server it cost 140 to 190 µs of CPU a frame, so a lane could fill its core at about 5,000 frames
a second ([ADR 0017](0017-lanes.md)). The whole feed reached 12,000 on an ordinary Tuesday
evening ([51204986589](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51204986589)),
6,000 for each of two lanes.

A profile of the running server that evening
([51218579147](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51218579147),
[saved](../../measurements/2026-12-23-host-profile-capture.txt)) says where 138 µs a frame went,
at 4,818 frames a second. Nearly all of it was moving frames, one at a time:

- **35%, the WebSocket library and its TLS reads:** it wakes a task for every message, and does
  its framing in Python.
- **31%, the event loop:** every frame woke the process, with a few system calls each.
- **15%, handing records to the Kafka client,** whose thread every frame woke too.
- **5%, metrics:** every frame updated Prometheus counters, which take a lock.
- **6%, our own code,** the stamp and the number.

## Decision
- **picows reads the sockets.** It does the framing in C and calls a function for each frame,
  with no task to wake.
- **Capture sleeps 10 ms between rounds of reading.** Meanwhile frames pile up in the sockets,
  and one round reads them all, so they share the wake-ups. `READ_PAUSE_MS` sets it, and 0
  reads each frame as it comes, as before.
- **Counting happens once a second.** Connections count in plain numbers, which the service
  turns into metrics. The delivery-time histogram samples every 16th record, as before.

CPU per frame, before and after, on the same machine
([51208699184](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51208699184),
[summary](../../measurements/2026-12-23-capture-cpu.json)):

| Frames a second | Before | After | With 20 ms |
| --- | --- | --- | --- |
| 4,500 | 50.7 µs | 25.2 µs | 23.3 µs |
| 8,800 | 41.8 µs | 20.2 µs | 18.8 µs |

The Python thread, which is the part one core has to hold, fell from 40.9 to 15.6 µs and
from 33.7 to 12.7 µs.

On the server, the evening it was deployed, at the same load before
([51250516803](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51250516803)) and after
([51250535681](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51250535681),
[both](../../measurements/2026-12-22-host-evening.json)):

| Capture | Before, 3 hours | After, 2 hours |
| --- | --- | --- |
| Frames a second, both lanes | 9,848 | 9,832 |
| Cores, lane 0 and lane 1 | 0.74 and 0.72 | 0.54 and 0.50 |
| CPU a frame | 144 and 153 µs | 102 and 110 µs |

## Alternatives
- **A third lane:** more processes doing the same wasteful thing, on a host whose total CPU is
  the limit.
- **Capture in Rust or Go:** the fastest, but a second language for the one part that has to
  be right about reconnects, order and sequence numbers, and those have tests here.
- **20 ms:** 7% less CPU for twice the delay.
- **Compression on the socket, to receive less:** the server doesn't offer it.

## Consequences
- **A frame's receive time can be up to 10 ms late,** since it's the time capture read it. The
  rows for trades and book changes use Polymarket's own time. Snapshots and gaps do use the
  receive time, and so do the delay measurements.
- **While capture sleeps, nothing else in it runs.** The heartbeats, the reconnects and the
  listing work in seconds, so they don't notice.
- picows has far fewer users than `websockets`. So the tests talk to capture through a server
  built on `websockets`: messages split over frames, a megabyte snapshot, closes with and
  without a reason, refused connections. `websockets` also stays for `pmrt.measure`, where a
  frame's exact time matters more than its cost.
