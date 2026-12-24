# 0028. The rows a minute leaves behind wait for the slow half minute to pass

- **Status:** accepted; changes when [ADR 0008](0008-processing-in-python.md)'s rows are written, not
  what they say
- **Date:** 2026-12-23

## Context
For half a minute after every fifth minute on the clock, the server is given less CPU time
([ADR 0016](0016-paid-vps.md)). That was also when the normalizer had the most to do. When a minute
ends, every token that changed in it is owed a row about its book. On a quarter hour every token is
owed its whole book, and on the hour its liquidity as well. A token's rows are written before its next
change. For the others a sweep began 5 seconds after the minute and took 20.

The first hour after [ADR 0026](0026-commit-when-delivered.md) and
[ADR 0027](0027-five-on-the-way.md) showed what that costs
([51418482296](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51418482296),
[saved](../../measurements/2026-12-23-host-afternoon.json)). In the usual 15 seconds the normalizers
processed 99% of the records within 2 seconds. In the first 30 after a fifth minute it took them up to
5. And after the one full hour in it, lane 1 was 5 to 10 seconds behind.

## Decision
- **The sweep begins 35 seconds after the minute,** and still takes 20. So it's over before the next
  minute ends.
- **When a connection closes, what its tokens are owed is written at once.** Whether a token was live
  on the hour is a column of its hourly row. A connection that closed after the hour and was back
  before the sweep would have counted as not live on it. With the sweep 5 seconds after the hour that
  was rare; with 35 it wouldn't be.
- **The delays are counted in finer steps.** A p99 is worked out from how many records fell between two
  steps, and between 1 and 30 seconds those were 1, 2, 5, 10 and 30: "4.7 s" said no more than
  "between 2 and 5". Now there are twelve.
- **`measure` shows the slowest moments,** 15 seconds at a time, next to what the server was given.

## Alternatives
- **Spreading the rows over the whole minute:** half of them would still fall into the slow part.
- **Waiting only after every fifth minute:** in the first seconds of the others the server is given a
  little less too, and one rule is easier to follow than two.
- **A third lane** ([ADR 0017](0017-lanes.md)): less work for each core, but more in total. It's next
  if this isn't enough for a busy evening.
- **A quieter machine:** only the provider can move the server. Worth asking for, whatever the
  software does.

## Consequences
- Every row says the same as before, and only the quiet tokens' rows come later: up to 55 seconds after
  their minute instead of 25. Trades and prices don't wait for a sweep.
- A connection that dies just before the hour is closed 30 to 40 seconds later, when it hasn't
  answered. The sweep has barely begun by then, so most of its tokens' hourly rows now say that they
  weren't live on the hour. They used to say that they were.
- A checkpoint holds the same state as before, so a rollback needs nothing special.

## Measured on the server
The evening before this was deployed ([51505531341](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51505531341),
[saved](../../measurements/2026-12-23-host-evening.json)) and the first night after
([51611419969](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51611419969),
[saved](../../measurements/2026-12-24-host-night.json)):

| | Evening before | First night after |
| --- | --- | --- |
| Frames a second | 9,846 | 8,275 |
| CPU time given, cores: average / 15 to 30 s after a fifth minute | 3.7 / 2.9 | 3.8 / 2.9 |
| **Processed within, 99% of the records** (lane 0 / lane 1) | 4.2 / 3.8 s | **1.9 / 1.9 s** |
| ... in the usual half minute after a fifth minute | 4.5 / 4.7 s | 2.0 / 2.4 s |
| ... in the usual minute with 5,000 to 6,000 frames a second in the lane | 1.7 / 1.9 s | 0.8 / 1.3 s |
| ... in the slowest five minutes | 22 / 9 s | 7 / 7 s |
| Records that took longer than 5 s | 0.34 / 0.26% | 0.09 / 0.08% |

The night was quieter, so the row for minutes with the same load says more than the total. The
evening's delays were still counted in the old steps: its 4 to 5 seconds mean between 2 and 5, and its
22 between 10 and 30.

What's left are moments when the server gets less CPU time than the platform needs, about 2.2 cores.
At 05:00, 11:17 and 12:00 UTC it was given 1.9 to 2.5, and the normalizers were 5 to 10 seconds behind.
