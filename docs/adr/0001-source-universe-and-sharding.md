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
  16 books (1.6%) ([evening run](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/50171525665)) and 2,000 or 5,000 got none ([run 1](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/50164311944)). 494 stays
  under that edge.
- A `price_change` carries all of a market's tokens and goes to every connection holding
  any of them. Dealt one by one, a market's two tokens sat on different connections and
  every update arrived twice: 570 messages a second against 235 for the same universe
  grouped by market ([50384493478](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/50384493478), [50385354338](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/50385354338)).
- The $1,000 cutoff keeps 99.9% of traded volume with 14% of open markets (P1, ADR 0003
  there).

## Consequences
- 66 connections for ~16,100 markets / ~32,200 tokens; ~11,000 messages a second on
  average ([50386014868](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/50386014868)).
- The full stream has no compression (permessage-deflate was refused on every connection).
- Analytics only: no trading, no raw data republished; Polymarket's Terms of Use
  (effective 2026-08-11) checked 2026-12-17. Kalshi stays out without written permission.
