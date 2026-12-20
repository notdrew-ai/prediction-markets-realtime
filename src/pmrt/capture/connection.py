"""One WebSocket connection to Polymarket's market channel, kept open for a set of tokens.

The connection reads frames as bytes (no decoding, no parsing), numbers them, and
hands them to the sink. It sends the text ``PING`` every 10 seconds, as the market
channel expects, and treats 30 seconds without a ``PONG`` as a dead connection. When
the server closes it (the 5-hour run saw 77 "1001 server shutting down" closes) or the
network fails, it reconnects with exponential backoff and jitter, starts a new
session, and subscribes to its whole token set again, which makes the server resend
every book.

Tokens can be added or removed while it runs. They're sent as ``operation`` frames on
the open socket and kept for the next reconnect.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import random
import time
from collections.abc import Callable, Iterable
from typing import Any, Protocol

import orjson
from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed, InvalidHandshake, InvalidStatus

from pmrt.capture.frames import Session
from pmrt.capture.sinks import Sink

log = logging.getLogger(__name__)

WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
USER_AGENT = "pmrt-capture/0.1 (+https://github.com/notdrew-ai)"
PONG = b"PONG"


class Events(Protocol):
    """What a connection reports, for metrics."""

    def frame(self, conn: str, size: int) -> None: ...

    def opened(self, conn: str) -> None: ...

    def closed(self, conn: str, reason: str) -> None: ...


class NoEvents:
    def frame(self, conn: str, size: int) -> None:
        return None

    def opened(self, conn: str) -> None:
        return None

    def closed(self, conn: str, reason: str) -> None:
        return None


def subscribe_message(tokens: Iterable[str], *, custom_features: bool = True) -> str:
    """The first frame on a new connection."""
    return orjson.dumps(
        {"assets_ids": list(tokens), "type": "market", "custom_feature_enabled": custom_features}
    ).decode()


def operation_message(tokens: Iterable[str], operation: str) -> str:
    """Add or remove tokens on an open connection ("subscribe" or "unsubscribe")."""
    return orjson.dumps({"assets_ids": list(tokens), "operation": operation}).decode()


class Connection:
    def __init__(
        self,
        name: str,
        tokens: Iterable[str],
        sink: Sink,
        *,
        url: str = WS_URL,
        heartbeat_s: float = 10.0,
        pong_timeout_s: float = 30.0,
        backoff_s: tuple[float, float] = (1.0, 30.0),
        stable_after_s: float = 60.0,
        open_timeout_s: float = 20.0,
        max_size: int = 64 << 20,
        proxy: str | None = None,
        events: Events | None = None,
        rng: random.Random | None = None,
        clock_ns: Callable[[], int] = time.time_ns,
    ) -> None:
        self.name = name
        self.tokens: dict[str, None] = dict.fromkeys(tokens)  # ordered set
        self.sink = sink
        self.url = url
        self.heartbeat_s = heartbeat_s
        self.pong_timeout_s = pong_timeout_s
        self.backoff_s = backoff_s
        self.stable_after_s = stable_after_s
        self.open_timeout_s = open_timeout_s
        self.max_size = max_size
        self.proxy = proxy
        self.events = events or NoEvents()
        self.rng = rng or random.Random()  # noqa: S311 (backoff jitter, not crypto)
        self.clock_ns = clock_ns
        self.ws: ClientConnection | None = None
        self.session: Session | None = None
        self.sessions = 0
        self.last_pong = 0.0
        self.closes: dict[str, int] = {}
        self.finished_sessions: list[dict[str, Any]] = []  # per-session counts, for the verifier
        self._lock = asyncio.Lock()  # one writer at a time on the socket

    async def run(self, stop: asyncio.Event) -> None:
        """Keep the connection open until ``stop`` is set."""
        backoff = self.backoff_s[0]
        while not stop.is_set():
            started = time.monotonic()
            reason = await self._session(stop)
            self.closes[reason] = self.closes.get(reason, 0) + 1
            if stop.is_set():
                return
            if time.monotonic() - started > self.stable_after_s:
                backoff = self.backoff_s[0]
            delay = backoff * self.rng.uniform(0.5, 1.0)
            log.info("%s closed (%s); reconnecting in %.1f s", self.name, reason, delay)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=delay)
            backoff = min(self.backoff_s[1], backoff * 2)

    async def add(self, tokens: Iterable[str]) -> list[str]:
        """Subscribe to more tokens; returns the ones that were new."""
        new = [t for t in tokens if t not in self.tokens]
        if new:
            self.tokens.update(dict.fromkeys(new))
            await self._operation(new, "subscribe")
        return new

    async def remove(self, tokens: Iterable[str]) -> list[str]:
        """Unsubscribe from tokens; returns the ones that were removed."""
        gone = [t for t in tokens if t in self.tokens]
        for token in gone:
            del self.tokens[token]
        if gone:
            await self._operation(gone, "unsubscribe")
        return gone

    async def _operation(self, tokens: list[str], operation: str) -> None:
        async with self._lock:
            ws, session = self.ws, self.session
            if ws is None or session is None:
                return  # sent with the full set on the next connect
            try:
                await ws.send(operation_message(tokens, operation))
            except ConnectionClosed:
                return  # the reader records the close; the next connect sends the full set
            fields: dict[str, Any] = {"tokens": len(tokens), "total": len(self.tokens)}
            if operation == "unsubscribe":
                fields["assets"] = tokens  # so the normalizer can drop their books
            self.sink.send(session.control(operation, **fields))

    async def _session(self, stop: asyncio.Event) -> str:
        """One WebSocket session, from connect to close. Returns why it ended."""
        session = Session(self.name, clock_ns=self.clock_ns)
        opened = False
        reason = "unknown"
        try:
            async with connect(
                self.url,
                user_agent_header=USER_AGENT,
                compression=None,  # the server didn't accept permessage-deflate (5-hour run)
                ping_interval=None,  # the market channel uses text PING frames instead
                ping_timeout=None,
                open_timeout=self.open_timeout_s,
                close_timeout=5,
                max_size=self.max_size,
                max_queue=4096,
                proxy=self.proxy,
            ) as ws:
                opened = True
                self.sessions += 1
                self.events.opened(self.name)
                async with self._lock:
                    self.ws, self.session = ws, session
                    self.sink.send(session.control("connected", tokens=len(self.tokens)))
                    await ws.send(subscribe_message(self.tokens))
                    # The whole set: the normalizer drops the books of tokens this connection
                    # held before and doesn't any more (removed while it was down, or moved).
                    self.sink.send(
                        session.control("subscribed", tokens=len(self.tokens), assets=list(self.tokens))
                    )
                self.last_pong = time.monotonic()
                beat = asyncio.create_task(self._heartbeat(ws))
                stopper = asyncio.create_task(self._close_on(stop, ws))
                try:
                    await self._read(ws, session)
                finally:
                    beat.cancel()
                    stopper.cancel()
                reason = self._close_reason(ws.close_code, ws.close_reason, stop)
        except ConnectionClosed as exc:
            code = exc.rcvd.code if exc.rcvd else None
            text = exc.rcvd.reason if exc.rcvd else ""
            reason = self._close_reason(code, text, stop)
        except InvalidStatus as exc:
            reason = f"http {exc.response.status_code}"
        except InvalidHandshake as exc:
            reason = type(exc).__name__
        except (OSError, TimeoutError) as exc:
            reason = type(exc).__name__
        finally:
            async with self._lock:
                self.ws, self.session = None, None
            if opened:
                self.sink.send(session.control("closed", reason=reason, data_records=session.data_records))
                self.events.closed(self.name, reason)
                self.finished_sessions.append(
                    {
                        "conn": self.name,
                        "session": session.id,
                        "last_seq": session.last_seq,
                        "data_records": session.data_records,
                        "reason": reason,
                    }
                )
        return reason

    async def _read(self, ws: ClientConnection, session: Session) -> None:
        while True:
            try:
                frame = await ws.recv(decode=False)
            except ConnectionClosed:
                return
            recv_ns = self.clock_ns()
            if frame == PONG:
                self.last_pong = time.monotonic()
                continue
            payload = frame if isinstance(frame, bytes) else bytes(frame)
            self.events.frame(self.name, len(payload))
            self.sink.send(session.data(payload, recv_ns))

    async def _heartbeat(self, ws: ClientConnection) -> None:
        while True:
            await asyncio.sleep(self.heartbeat_s)
            if time.monotonic() - self.last_pong > self.pong_timeout_s:
                log.warning("%s: no PONG for %.0f s, closing", self.name, self.pong_timeout_s)
                await ws.close(code=4000, reason="no PONG")
                return
            try:
                await ws.send("PING")
            except ConnectionClosed:
                return

    @staticmethod
    async def _close_on(stop: asyncio.Event, ws: ClientConnection) -> None:
        await stop.wait()
        await ws.close(code=1000, reason="capture stopping")

    @staticmethod
    def _close_reason(code: Any, text: str | None, stop: asyncio.Event) -> str:
        if stop.is_set():
            return "stopped"
        return f"{code} {text or ''}".strip()
