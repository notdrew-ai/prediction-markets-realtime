# 0001. Source, universe, and connections grouped by market

- **Status:** accepted
- **Date:** 2026-12-18

## Context
Polymarket's market WebSocket (`wss://ws-subscriptions-clob.polymarket.com/ws/market`) is
public and needs no login. It sends order-book snapshots, price changes, best bid/ask
updates, trades and market events for the tokens a connection subscribes to. Nothing
documents how many tokens one connection can carry, or how updates for a market split
across connections behave.

## Decision
- **Universe:** every open market with at least $1,000 of lifetime volume, the same
  cutoff as the Prediction Markets Pipeline. It's listed from the Gamma API at start and
  every 5 minutes; new markets are subscribed and closed ones unsubscribed on the open
  sockets.
- **Connections:** at most 494 tokens each, and each market's tokens on one connection.

## Why
- Connections of 495 tokens got every book. In single-connection probes, 1,000 tokens got
  16 books (1.6%) ([evening run](../../measurements/runs/50171525665.md)) and 2,000 or 5,000 got none ([run 1](../../measurements/runs/50164311944.md)). 494 stays
  under that edge.
- A `price_change` carries all of a market's tokens and goes to every connection holding
  any of them. Dealt one by one, a market's two tokens sat on different connections and
  every update arrived twice: 570 messages a second against 235 for the same universe
  grouped by market ([50384493478](../../measurements/runs/50384493478.md), [50385354338](../../measurements/runs/50385354338.md)).
- The $1,000 cutoff keeps 99.9% of traded volume with 14% of open markets (P1, ADR 0003
  there).

## What it misses
*Added on 2026-12-30.* Capture looks every 5 minutes, so a market that passes $1,000 and closes in between is
never seen. On December 29, 3,764 markets closed with that much traded, and the store has 3,098 of them (82.3%). Of
the 666 others, 664 were on where a coin's price is minutes later. I looked at 50 of them: once they had passed $1,000,
they were open for another 3.2 minutes in the usual case, and 45 of them for less than 6
([52862997594](../../measurements/runs/52862997594.md)).

Polymarket's volume counts a share as a dollar, whatever was paid for it. In dollars paid, $1,000 of it is about
$540 in the usual case ([52361503439](../../measurements/runs/52361503439.md), 150 markets).

## Consequences
- 66 connections for ~16,100 markets / ~32,200 tokens; ~11,000 messages a second on
  average ([50386014868](../../measurements/runs/50386014868.md)). With the soccer markets of
  [ADR 0033](0033-soccer-totals-and-spreads.md) it's 108 connections
  ([52615708075](../../measurements/runs/52615708075.md)).
- The full stream has no compression (permessage-deflate was refused on every connection).
- Analytics only: no trading, no raw data republished; Polymarket's Terms of Use
  (effective 2026-08-11) checked 2026-12-17. Kalshi stays out without written permission.
