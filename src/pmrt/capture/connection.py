"""One WebSocket connection to Polymarket's market channel, kept open for a set of tokens.

The connection reads frames as bytes (no decoding, no parsing), numbers them, and
hands them to the sink. It sends the text ``PING`` every 10 seconds, as the market
channel expects, and gives a connection up after 30 seconds without a ``PONG``: it's dead, or so
far behind that the answer waits in line behind old data. The gap's reason says which. When
the server closes it (the 5-hour run saw 77 "1001 server shutting down" closes) or the
network fails, it reconnects with exponential backoff and jitter, starts a new
session, and subscribes to its whole token set again, which makes the server resend
every book.

Frames are read by picows, which parses them in C and calls ``_Reader`` for each one as
it arrives. A library with a ``recv()`` per message switches tasks for every frame, and
on the host that and its parsing were most of a frame's cost (ADR 0021).

Tokens can be added or removed while it runs. They're sent as ``operation`` frames on
the open socket and kept for the next reconnect.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import logging
import random
import ssl
import time
from collections.abc import Callable, Iterable
from typing import Any

import orjson
from picows import WSFrame, WSListener, WSMsgType, WSTransport, ws_connect
from picows.common import WSHandshakeError, WSProtocolError

from pmrt.capture import sockets
from pmrt.capture.frames import Session
from pmrt.capture.sinks import Sink

log = logging.getLogger(__name__)

WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
USER_AGENT = "pmrt-capture/0.1 (+https://github.com/notdrew-ai)"
PONG = b"PONG"
ABNORMAL = 1006  # the close code for a connection that ended without a close frame


def subscribe_message(tokens: Iterable[str]) -> str:
    """The first frame on a new connection. It leaves out ``custom_feature_enabled``: that brings
    ``best_bid_ask``, a message in five that says what the price changes say too, and results,
    which are looked up instead (ADR 0029)."""
    return orjson.dumps({"assets_ids": list(tokens), "type": "market"}).decode()


def operation_message(tokens: Iterable[str], operation: str) -> str:
    """Add or remove tokens on an open connection ("subscribe" or "unsubscribe")."""
    return orjson.dumps({"assets_ids": list(tokens), "operation": operation}).decode()


@functools.cache
def _tls() -> ssl.SSLContext:
    """One context for every connection: loading the CA certificates takes milliseconds."""
    return ssl.create_default_context()


async def _wait(stop: asyncio.Event, seconds: float) -> None:
    """Sleep, or until ``stop`` is set."""
    with contextlib.suppress(TimeoutError):
        await asyncio.wait_for(stop.wait(), timeout=seconds)


def silence(ws: WSTransport, heard_s: float, quiet_s: float) -> str:
    """Why a connection hasn't answered for ``quiet_s``, as far as this side can tell. ``heard_s``:
    how long ago capture read anything from it. If the kernel had no packet either, the connection is
    dead. If it had, capture didn't get around to reading it. And if frames kept coming, it's behind:
    the answer is in line after them."""
    seen = sockets.state(ws)
    if seen is None:
        return "4000 no PONG"
    long = 0.8 * quiet_s
    if seen.packet_s > long:
        return "4000 no PONG, nothing arrived"
    return "4000 no PONG, packets not read" if heard_s > long else "4000 no PONG, but other frames"


class _Reader(WSListener):
    """Hands each whole message to ``on_message`` as it's read, and keeps how the server
    closed the connection. picows answers WebSocket pings itself."""

    def __init__(self, on_message: Callable[[bytes], None]) -> None:
        super().__init__()
        self.on_message = on_message
        self.parts: list[bytes] = []  # a message still arriving, split over several frames
        self.close_code = ABNORMAL
        self.close_text = ""

    def on_ws_frame(self, transport: WSTransport, frame: WSFrame) -> None:
        kind = frame.msg_type
        if kind == WSMsgType.TEXT or kind == WSMsgType.BINARY or kind == WSMsgType.CONTINUATION:
            payload = frame.get_payload_as_bytes()
            if not frame.fin:
                self.parts.append(payload)
                return
            if self.parts:
                payload = b"".join([*self.parts, payload])
                self.parts.clear()
            self.on_message(payload)
        elif kind == WSMsgType.CLOSE:
            body = frame.get_payload_as_bytes()
            self.close_code = int.from_bytes(body[:2], "big") if len(body) >= 2 else 1005  # 1005: no code
            self.close_text = body[2:].decode(errors="replace")
            transport.send(WSMsgType.CLOSE, body[:2])
            transport.disconnect()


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
        on_open: Callable[[str], None] | None = None,
        on_close: Callable[[str, str], None] | None = None,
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
        self.on_open = on_open
        self.on_close = on_close
        self.rng = rng or random.Random()  # noqa: S311 (backoff jitter, not crypto)
        self.clock_ns = clock_ns
        self.ws: WSTransport | None = None
        self.session: Session | None = None
        self.sessions = 0
        self.last_pong, self.last_pong_ns = 0.0, 0
        # Plain numbers, which the service turns into metrics once a second: a Prometheus
        # counter takes a lock, too much for every frame
        self.frames = 0
        self.bytes = 0
        self.last_frame_ns = 0
        self.packets, self.out_of_order, self.unread = 0, 0, 0  # what ``look`` saw
        self._looked = (0, 0, 0)  # at which session's socket, and what it had
        self.closes: dict[str, int] = {}
        self.finished_sessions: list[dict[str, Any]] = []  # per-session counts, for the verifier

    async def run(self, stop: asyncio.Event, wait_s: float = 0.0) -> None:
        """Keep the connection open until ``stop`` is set. It opens after ``wait_s``."""
        backoff = self.backoff_s[0]
        if wait_s:
            await _wait(stop, wait_s)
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
            await _wait(stop, delay)
            backoff = min(self.backoff_s[1], backoff * 2)

    def add(self, tokens: Iterable[str]) -> list[str]:
        """Subscribe to more tokens; returns the ones that were new."""
        new = [t for t in tokens if t not in self.tokens]
        if new:
            self.tokens.update(dict.fromkeys(new))
            self._operation(new, "subscribe")
        return new

    def remove(self, tokens: Iterable[str]) -> list[str]:
        """Unsubscribe from tokens; returns the ones that were removed."""
        gone = [t for t in tokens if t in self.tokens]
        for token in gone:
            del self.tokens[token]
        if gone:
            self._operation(gone, "unsubscribe")
        return gone

    def _operation(self, tokens: list[str], operation: str) -> None:
        ws, session = self.ws, self.session
        if ws is None or session is None or ws.is_disconnected:
            return  # sent with the full set on the next connect
        ws.send(WSMsgType.TEXT, operation_message(tokens, operation))
        fields: dict[str, Any] = {"tokens": len(tokens), "total": len(self.tokens)}
        if operation == "unsubscribe":
            fields["assets"] = tokens  # so the normalizer can drop their books
        self.sink.send(session.control(operation, **fields))

    def look(self) -> None:
        """Bring the packet counts up to date. The kernel's start again with every socket."""
        seen = sockets.state(self.ws)
        self.unread = seen.unread if seen else 0
        if seen:
            session, packets, out_of_order = self._looked
            if session != self.sessions:
                packets, out_of_order = 0, 0
            self.packets += seen.packets - packets
            self.out_of_order += seen.out_of_order - out_of_order
            self._looked = (self.sessions, seen.packets, seen.out_of_order)

    async def _session(self, stop: asyncio.Event) -> str:
        """One WebSocket session, from connect to close. Returns why it ended."""
        session = Session(self.name, clock_ns=self.clock_ns)
        send, data, clock_ns = self.sink.send, session.data, self.clock_ns

        def on_message(payload: bytes) -> None:  # every frame comes through here
            now = clock_ns()
            if payload == PONG:
                self.last_pong, self.last_pong_ns = time.monotonic(), now
                return
            self.frames += 1
            self.bytes += len(payload)
            self.last_frame_ns = now
            send(data(payload, now))

        reader = _Reader(on_message)
        ending: list[str] = []  # why, when capture is the one that ends it
        try:
            async with asyncio.timeout(self.open_timeout_s):
                ws, _ = await ws_connect(
                    lambda: reader,
                    self.url,
                    ssl_context=_tls() if self.url.startswith("wss:") else None,
                    websocket_handshake_timeout=self.open_timeout_s,
                    extra_headers={"User-Agent": USER_AGENT},
                    max_frame_size=self.max_size,
                    proxy=self.proxy,
                )
        except WSHandshakeError as exc:
            return f"http {int(exc.response.status)}" if exc.response else type(exc).__name__
        except (OSError, TimeoutError) as exc:
            return type(exc).__name__

        self.sessions += 1
        if self.on_open:
            self.on_open(self.name)
        self.ws, self.session = ws, session
        self.sink.send(session.control("connected", tokens=len(self.tokens)))
        ws.send(WSMsgType.TEXT, subscribe_message(self.tokens))
        # The whole set: the normalizer drops the books of tokens this connection held
        # before and doesn't any more (removed while it was down, or moved).
        self.sink.send(session.control("subscribed", tokens=len(self.tokens), assets=list(self.tokens)))
        self.last_pong, self.last_pong_ns = time.monotonic(), clock_ns()
        helpers = [
            asyncio.create_task(self._heartbeat(ws, ending)),
            asyncio.create_task(self._close_on(stop, ws)),
        ]
        try:
            await ws.wait_disconnected()
        except WSProtocolError as exc:  # a frame that breaks the protocol, or over max_size
            ending.append(f"{int(exc.code.value)} {exc}")
        except Exception as exc:  # raised while handling a frame: reconnect rather than go quiet
            log.exception("%s: handling a frame failed", self.name)
            ending.append(type(exc).__name__)
        finally:
            for task in helpers:
                task.cancel()
            self.ws, self.session = None, None
        if stop.is_set():
            reason = "stopped"
        else:
            reason = ending[0] if ending else f"{reader.close_code} {reader.close_text}".strip()
        # When the last frame or PONG arrived is when the gap began: a connection that dies
        # goes quiet, and it takes capture half a minute to give up on it
        last_ns = max(self.last_frame_ns, self.last_pong_ns)
        self.sink.send(
            session.control("closed", reason=reason, data_records=session.data_records, last_recv_ns=last_ns)
        )
        if self.on_close:
            self.on_close(self.name, reason)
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

    async def _heartbeat(self, ws: WSTransport, ending: list[str]) -> None:
        while True:
            await asyncio.sleep(self.heartbeat_s)
            if ws.is_disconnected:
                return
            if time.monotonic() - self.last_pong > self.pong_timeout_s:
                heard_ns = max(self.last_frame_ns, self.last_pong_ns)
                reason = silence(ws, (self.clock_ns() - heard_ns) / 1e9, self.pong_timeout_s)
                log.warning("%s: %s for %.0f s, closing", self.name, reason, self.pong_timeout_s)
                ending.append(reason)
                ws.disconnect(graceful=False)  # it doesn't answer, so don't wait for it
                return
            ws.send(WSMsgType.TEXT, "PING")

    @staticmethod
    async def _close_on(stop: asyncio.Event, ws: WSTransport) -> None:
        await stop.wait()
        ws.send(WSMsgType.CLOSE, (1000).to_bytes(2, "big") + b"capture stopping")
        ws.disconnect()
