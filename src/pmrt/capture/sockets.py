"""What the kernel knows about a connection's socket and capture doesn't: when the last packet
came, how many came after a hole, and how much waits to be read.

Together they say why updates come late. If packets get lost on the way, TCP sends them again and
everything behind them waits: many come out of order. If capture is too slow, what has arrived
waits to be read. If it's neither, the delay is on Polymarket's side. (ADR 0022)
"""

from __future__ import annotations

import socket
import struct
import sys
from typing import NamedTuple

from picows import WSTransport

try:
    import fcntl
    import termios
except ImportError:  # Windows, where the tests run too
    fcntl = termios = None  # type: ignore[assignment]

# Where Linux's struct tcp_info has them (include/uapi/linux/tcp.h; new fields go to its end)
LAST_DATA_RECV, DATA_SEGS_IN, RCV_OOOPACK = 52, 152, 224


class SocketState(NamedTuple):
    packet_s: float  # since the last packet with data
    packets: int  # with data, since the connection opened
    out_of_order: int  # of those, how many came after a hole
    unread: int  # bytes that have arrived and wait for capture


def state(ws: WSTransport | None) -> SocketState | None:
    """None if there's no way to know: not Linux, or the socket is gone."""
    try:
        sock = ws.underlying_transport.get_extra_info("socket")
        info = sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_INFO, 256)
        last, packets, out_of_order = (
            struct.unpack_from("I", info, at)[0] for at in (LAST_DATA_RECV, DATA_SEGS_IN, RCV_OOOPACK)
        )
        unread = fcntl.ioctl(sock.fileno(), termios.FIONREAD, bytes(4))
    except (AttributeError, OSError, ValueError, struct.error):
        return None
    return SocketState(last / 1000, packets, out_of_order, int.from_bytes(unread, sys.byteorder))
