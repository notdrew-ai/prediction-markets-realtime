# 0015. Alerts reach a phone through ntfy

- **Status:** accepted
- **Date:** 2026-12-20

## Context
Alerts went only to the platform's own alert log, which nobody reads while it runs
unattended. P1's outages showed what that costs: its failure alerts sat for days.
Andrew wanted them on his phone, for free, without an account to look after.

## Decision
The alert log sends every critical and warning alert, and its resolution, to a ntfy
topic when `NTFY_TOPIC` is set: ntfy's JSON publish to https://ntfy.sh, read by its free
phone app. Critical alerts use ntfy's highest priority (it rings through), warnings high,
resolutions normal; tapping one opens the alert's runbook section. Sending runs on a
background thread with up to 5 tries (2, 4, 8, 16 s apart), so a slow ntfy never holds up
the log, and what still fails is logged and counted. The Watchdog stays out.

Without an account, the topic name is the topic's only key, so it lives in `.env`, goes
in the request body rather than the URL, and is never logged.

Turned down:
- Email through Gmail's SMTP: an app password to create and keep, and mail is easy to miss.
- A Telegram bot: a bot token and a chat id, for the same result.
- Alertmanager's webhook straight to ntfy: the phone would show Alertmanager's raw JSON,
  with no priority or runbook link.

## Consequences
A third party sits in the alert path, with its own rate limits, so the alert log keeps
every alert whatever ntfy does. The chaos test proves the whole path: its alerts go to a
throwaway topic, and the ClickHouse outage must be read back from it, firing and
resolved.
