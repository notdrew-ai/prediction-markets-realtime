"""What the kernel counts on the way to capture, from its own files' formats."""

from __future__ import annotations

import importlib.util
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / "infra/vm/packets.py"


def packets():
    spec = importlib.util.spec_from_file_location("host_packets", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_card_is_the_one_behind_the_default_route():
    routes = (
        "Iface\tDestination\tGateway \tFlags\n"
        "docker0\t000011AC\t00000000\t0001\n"
        "eth0\t00000000\t0100A8C0\t0003\n"
        "eth0\t0000A8C0\t00000000\t0001\n"
    )
    assert packets().way_out(routes) == "eth0"


def test_the_kernels_queues_count_in_hex_one_line_per_cpu():
    softnet = "0000c80b 00000002 0000000a 00000000\n0000b7dd 00000000 00000000 00000000\n"
    assert packets().cpus(softnet) == [(51211, 2, 10), (47069, 0, 0)]


def test_the_cards_ring_now_and_at_most():
    ethtool = (
        "Ring parameters for eth0:\nPre-set maximums:\nRX:\t\t1024\nRX Mini:\tn/a\nTX:\t\t1024\n"
        "Current hardware settings:\nRX:\t\t256\nRX Mini:\tn/a\nTX:\t\t256\n"
    )
    host = packets()
    assert host.ring(ethtool) == "room for 256 packets, up to 1024"
    assert host.ring(ethtool.replace("1024", "256")) == "room for 256 packets, its most"


def test_the_interrupt_of_the_cards_first_queue():
    interrupts = (
        "           CPU0       CPU1       \n"
        " 47:          0          0 PCI-MSIX-0000:00:08.0   0-edge      virtio1-config\n"
        " 48:       8587          0 PCI-MSIX-0000:00:08.0   1-edge      virtio1-input.0\n"
        " 49:          0       6055 PCI-MSIX-0000:00:08.0   2-edge      virtio1-output.0\n"
        "NMI:          0          0   Non-maskable interrupts\n"
    )
    assert packets().interrupt(interrupts, "virtio1") == "48"


def test_tcp_says_whether_packets_were_lost_or_overtaken():
    host = packets()
    seen = host.tcp(
        "Tcp: RtoAlgorithm InSegs OutSegs\nTcp: 1 1000 900\n"
        "TcpExt: TCPOFOQueue TCPDSACKOldSent TCPDSACKOfoSent TCPRcvQDrop TCPOFODrop\n"
        "TcpExt: 50 3 1 0 2\n"
    )
    assert host.describe({"capture": seen}) == [
        "  TCP in capture: 1,000 packets, 50 after a hole (5.00%), 4 came twice, 2 dropped"
    ]


def test_what_the_card_and_the_queues_dropped():
    card = {"rx_packets": 1000, "rx_bytes": 9, "rx_dropped": 1, "rx_missed_errors": 2, "rx_fifo_errors": 3}
    lines = packets().describe({"card": card, "CPU 0": {"handled": 1000, "dropped": 0, "stopped": 7}})
    assert lines == [
        "  the card: 1,000 packets, 6 dropped",
        "  the kernel's queue, CPU 0: 1,000 packets, 0 dropped, stopped early 7 times",
    ]


def test_how_evenly_the_connections_share_the_frames():
    assert packets().shared([100.0, 10.0, 40.0, 900.0, 20.0, 30.0]) == (
        "6 connections got 1,100 frames a second in the last hour. "
        "The busiest: 900, 100, 40, 30, 20. The one in the middle: 35"
    )


def test_a_row_for_each_half_hour_that_has_numbers():
    host = packets()
    begin, step = 1798419600, 1800  # 2026-12-28 01:00 UTC
    columns = {
        "frames/s": {begin + step: 8462.4, begin + 2 * step: 9001.0},
        "after a hole": {begin + step: 0.0217},
    }
    header, first, second = host.rows(columns, begin, step, 3)
    assert header.split() == ["from", "(UTC)", "frames/s", "after", "a", "hole"]
    assert first.split() == ["12-28", "01:00", "8,462", "2.2%"]
    assert second.split() == ["12-28", "01:30", "9,001", "-"]
