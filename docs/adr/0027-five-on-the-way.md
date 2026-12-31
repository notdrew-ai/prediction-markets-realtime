# 0027. Capture has at most five messages on their way to the broker

- **Status:** accepted; changes how much a message of [ADR 0025](0025-rounds-as-messages.md) holds,
  and when it leaves
- **Date:** 2026-12-23

## Context
Capture gave what it read every 10 ms to its Kafka client, librdkafka, which sent what it had every
50 ms. The broker answers a request once it's on the disk. On the server that takes about a
millisecond, and up to 18 ms for 99% of them
([its first night](../../measurements/runs/51406145636.md)).
But it shares its disk with other customers' servers, and no one promises that it stays quick.
(*Corrected on 2026-12-28:* it answered from memory then, and only waits for the disk since
[ADR 0036](0036-after-a-power-cut.md).)

Tried with a broker that answers late, two things went wrong. To never repeat or reorder a message,
librdkafka
[holds a partition's next request back](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_broker.c#L4435-L4444)
while five of its messages or more are unanswered. A request held five rounds, so there was only ever
one on its way:

- **Capture fell behind for good.** A request holds 1 MB at most. If each takes half a second, that's
  2 MB a second, less than an ordinary evening brings.
- **It used a whole core for nothing.** Frames that have waited their 50 ms are due, so the client's
  thread asks to be woken at once, over and over, until the answer comes.

On the server the thread hardly uses any CPU
([0.06 of a core](../../measurements/runs/51406771654.md)),
as long as the answers are quick. A slow disk would have cost the server up to two cores of the six
at the same moment.

## Decision
- **Capture puts its messages together itself.** One holds 50 ms of frames, and leaves at once, as a
  request of its own.
- **At most five are on their way,** as many as librdkafka sends. None ever waits in its queue. (*Since
  2026-12-31* the first one after a start goes alone: [ADR 0041](0041-the-first-message-goes-alone.md).)
- **While the broker is behind, the next message grows,** up to 2 MB, and leaves with the next answer.
  Full ones wait in memory, in order, up to 768 MB together. That's as much as before, when 256 MB
  of it were in the client.

Capture's sender before and after, against a stand-in for the broker that answers every request after
the same time ([51403326570](../../measurements/runs/51403326570.md)):

| The broker answers after | Frames a second | 99% in the broker within: before | after | The client's thread: before | after |
| --- | --- | --- | --- | --- | --- |
| 5 ms | 4,500 | 0.10 s | 0.06 s | 0.01 cores | 0.01 |
| 60 ms | 4,500 | 0.16 s | 0.12 s | 0.12 | 0.01 |
| 200 ms | 4,500 | 0.44 s | 0.26 s | 0.74 | 0.01 |
| 200 ms | 9,000 | 9.8 s, and growing | 0.26 s | 1.00 | 0.03 |
| 500 ms | 4,500 | 14.9 s, and growing | 0.75 s | 1.00 | 0.01 |
| 500 ms | 9,000 | 22.7 s, and growing | 0.77 s | 1.00 | 0.02 |

With a quick broker the CPU per frame stays the same.

## Alternatives
- **Leaving it, since the disk is quick today:** the first slow evening would lose the server its
  spare CPU and leave frames in memory, right when nobody can look into it.
- **Letting the client wait longer (`linger.ms`):** it starts to spin a little later, and every frame
  waits longer.
- **Without the protection against repeats:** many requests at once, but a retry could change the
  order of the frames, and the books are rebuilt from it.
- **More partitions:** the same problem with the order ([ADR 0007](0007-raw-topic.md)).

## Consequences
- `pmrt_capture_sink{stat="messages_on_the_way"}` is at 5 while the broker is slow.
- The CaptureOverflowing alert comes sooner. It used to take 256 MB in the client before anything
  waited in capture.
- The normalizer reads fewer, larger messages. Their format is the same, so either version of it
  reads what the other version of capture wrote.
