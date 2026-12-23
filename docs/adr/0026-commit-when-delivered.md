# 0026. The normalizer goes on while the broker takes its rows in

- **Status:** accepted; changes when offsets are committed, not the order of
  [ADR 0006](0006-delivery-and-dedup.md): a record's offset still comes after all its rows
- **Date:** 2026-12-23

## Context
Once a second the normalizer stopped, waited until the broker had every row it had published, and
then committed the raw offsets behind them. A checkpoint waited the same way. While the broker is
quick, that costs milliseconds.

The broker isn't always quick: it answers a request once its rows are on the disk. And one request
holds the rows of one partition. The derived topics have 36 partitions, and a producer that never
repeats or reorders a row has at most five requests on their way. So one such wait can take several
of the broker's answers, one after the other.

It takes the most right after a full hour or a quarter hour, when the normalizer writes the book of
every token. Four of the five worst moments of the server's first evening and night came then, with
the normalizers up to 29 s behind
([evening](../../measurements/2026-12-22-host-evening.json),
[night](../../measurements/2026-12-23-host-night.json)).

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
  row of that second (`pmrt_normalizer_receive_to_delivered_seconds`). Otherwise the wait would only
  have moved to where nothing shows it.
- **A row the broker refuses stops the service,** and so does one it hasn't taken after 60 s. After
  an error nothing more is committed or saved, since the state may hold half a round. The service
  starts again from its last checkpoint.
- **A clean stop still waits** for everything, then commits and saves.

## Alternatives
- **Not waiting, with one producer:** tried first. The normalizer looked up to date, but the rows
  reached the broker later than before.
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
