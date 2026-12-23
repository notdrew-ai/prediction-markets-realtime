# 0015. Alerts reach a phone through ntfy

- **Status:** accepted
- **Date:** 2026-12-20; the dead man's switch added 2026-12-22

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
the log, and what still fails is logged and counted.

The Watchdog, an alert that always fires, takes another way out: a dead man's switch.
Every minute Alertmanager sends it to the alert log, which requests the ping URL of a
check at healthchecks.io (`HEARTBEAT_URL`). When 7 minutes pass without one (a period of
2 minutes and 5 of grace), healthchecks.io rings the phone through the same ntfy topic,
and emails as a second way. So the alarm for "this server is gone" comes from somewhere
else, and it covers every link: the host, Docker, Prometheus, Alertmanager, the alert log
and the network. Seven minutes is long enough for a deploy or a reboot to pass quietly,
and rings well within the goal of 10. If healthchecks.io can't be reached, the alert log
answers Alertmanager with a 502, so `AlertsNotDelivered` fires.

Without an account, the topic name is the topic's only key, so it lives in `.env`, goes
in the request body rather than the URL, and is never logged. The ping URL is the same
kind of secret, handled the same way.

Turned down:
- Email through Gmail's SMTP: an app password to create and keep, and mail is easy to miss.
- A Telegram bot: a bot token and a chat id, for the same result.
- Alertmanager's webhook straight to ntfy: the phone would show Alertmanager's raw JSON,
  with no priority or runbook link.
- For the dead man's switch, a scheduled GitHub Actions run that checks the server: GitHub
  starts them late when it's busy, and nothing on the server listens to the internet.

## Consequences
A third party sits in the alert path, with its own rate limits, so the alert log keeps
every alert whatever ntfy does. The chaos test proves the whole path: its alerts go to a
throwaway topic, and the ClickHouse outage must be read back from it, firing and
resolved. It also stands in for the check: heartbeats must keep arriving every minute
while everything else breaks.

On the server, `infra/vm/drill.sh` proves the switch for real: it stops the whole stack,
reads the topic until the phone has been told, starts the stack again and waits for the
all-clear. It fails if that took more than 10 minutes. The first one, on 2026-12-23: the phone
rang 6 min 19 s after the stop, and had the all-clear 21 s after the restart
([51364727420](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/51364727420)).
