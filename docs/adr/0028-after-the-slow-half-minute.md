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
