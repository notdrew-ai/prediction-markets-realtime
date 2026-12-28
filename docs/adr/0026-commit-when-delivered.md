# 0026. The normalizer goes on while the broker takes its rows in

- **Status:** accepted; changes when offsets are committed, not the order of
  [ADR 0006](0006-delivery-and-dedup.md): a record's offset still comes after all its rows
- **Date:** 2026-12-23

## Context
Once a second the normalizer stopped, waited until the broker had every row it had published, and
then committed the raw offsets behind them. A checkpoint waited the same way.

On the server's first night the normalizers fell 10 to 30 s behind for a moment
([measured](../../measurements/2026-12-23-host-night.json)), and this wait was the first suspect. It
wasn't the cause: the broker answered 99% of its requests within 18 ms that night
([51406145636](../../measurements/runs/51406145636.md)).
But looking for it showed what the wait would do on a slow disk. The broker answers a request once
it's on the disk, and each request holds the rows of one partition. There are 36 partitions, and a
producer that never repeats or reorders a row has at most five requests on their way. So one wait can
take several answers, one after the other, and nothing is processed meanwhile. It takes the most right
after a full hour, when the normalizer writes the book of every token.

*Corrected on 2026-12-28:* the broker didn't wait for the disk yet. It answered from memory, so those 18 ms
say nothing about the disk. Since [ADR 0036](0036-after-a-power-cut.md) it does.

## Decision
- **What's published in a second is a stretch.** It counts the rows the broker hasn't answered for.
  When the second is over, the stretch gets the raw offsets it reached, and the next one begins at
  once.
- **A stretch is committed when it, and every one before it, has been delivered.** So nothing is
  committed ahead of its rows, as before. A checkpoint belongs to a stretch too: its state is encoded
  when the stretch ends, and written once the rows are delivered.
- **The rollups have a producer of their own,** which sends once a second, up to 4 MB a request.
  Trades and prices have five requests of their own, and don't queue behind thousands of books.
- **The delay is measured to the end:** from capture receiving a record to the broker having every
  row of that second (`pmrt_normalizer_receive_to_delivered_seconds`).
- **A row the broker refuses stops the service,** and so does one it hasn't taken after 60 s. After
  an error nothing more is committed or saved, since the state may hold half a round. The service
  starts again from its last checkpoint.
- **A clean stop still waits** for everything, then commits and saves.

The rollups' producer and the new number came second. The first version of this had one producer, and
it looked perfect in the only number there was, the delay until a record is processed. But its rows
reached the broker later than before. This is how soon 99% of them did, at 4,500 records a second and
through a full hour, against a stand-in for the broker that answers every request after the same time
([51403326570](../../measurements/runs/51403326570.md),
the first of its two rounds):

| The broker answers after 500 ms | Before | Not waiting | Not waiting, and two producers |
| --- | --- | --- | --- |
| A record is processed | 3.2 s | 0.24 s | 0.24 s |
| Its trades and prices are in the broker | 5.5 s | 7.1 s | 2.0 s |
| Every row of its second is | 7.0 s | 10.9 s | 3.1 s |

With answers after 60 ms, trades and prices are in the broker within 0.38 s instead of 0.63. The
rollups come later than before, 1.4 s instead of 0.8, since they wait for each other on purpose.

## Alternatives
- **Committing less often:** fewer waits, each as long as the broker is slow.
- **A producer for each topic:** nine clients, each with its own threads, for topics that mostly have
  little to send.
- **Fewer partitions:** a topic can't lose any without being made again.
- **A producer that may repeat or reorder rows:** a late change writes its row again under the same
  id, so the order counts.
- **Not waiting for the broker's disk (`acks=1`):** a crash of the broker could lose rows whose
  offsets are committed.

## Consequences
- A slow broker no longer shows in how far behind the normalizer is, only in the new number.
- After a crash there's up to the broker's delay more to derive again. The rows' ids absorb it.
- Up to 256 MB of rows can wait in each producer. When one is full, the processing waits too.
