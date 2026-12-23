# 0027. Capture has at most five messages on their way to the broker

- **Status:** accepted; changes how much a message of [ADR 0025](0025-rounds-as-messages.md) holds,
  and when it leaves
- **Date:** 2026-12-23

## Context
Capture gave what it read every 10 ms to its Kafka client, librdkafka, which sent what it had every
50 ms. The broker answers a request once it's on the disk, and on the server that sometimes takes
long: on the first night, 1 in 100 took more than 0.9 s
([measured](../../measurements/2026-12-23-host-night.json)).

When it does, two things went wrong. To never repeat or reorder a message, librdkafka
[holds a partition's next request back](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_broker.c#L4435-L4444)
while five of its messages or more are unanswered. A request held five rounds, so there was only ever
one on its way:

- **Capture fell behind.** A request holds 1 MB at most. If each takes half a second, that's 2 MB a
  second, less than an ordinary evening brings.
- **It used up to a whole core for nothing.** Frames that have waited their 50 ms are due, so the
  client's thread asks to be woken at once, over and over, until the answer comes.

So when the disk was slow, capture took CPU from everything else on the server, the broker included.

## Decision
- **Capture puts its messages together itself.** One holds 50 ms of frames, and leaves at once, as a
  request of its own.
- **At most five are on their way,** as many as librdkafka sends. None ever waits in its queue.
- **While the broker is behind, the next message grows,** up to 2 MB, and leaves with the next answer.
  Full ones wait in memory, in order, up to 768 MB together. That's as much as before, when 256 MB
  of it were in the client.

## Alternatives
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
