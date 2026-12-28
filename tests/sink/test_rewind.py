"""After a restart of the server the sink reads the last 15 minutes before it stopped again."""

from __future__ import annotations

import pytest
from confluent_kafka import OFFSET_END, OFFSET_INVALID, TopicPartition

from pmrt.sink import rewind

MINUTE = 60_000


class Message:
    def __init__(self, topic, partition, written_ms):
        self.where, self.written_ms = (topic, partition), written_ms

    def topic(self):
        return self.where[0]

    def partition(self):
        return self.where[1]

    def timestamp(self):
        return 1, self.written_ms

    def error(self):
        return None


class Broker:
    """A message a minute in each partition; ``commits``: how far each was read. It's the consumer and
    the reader in one."""

    def __init__(self, sizes, commits):
        self.sizes, self.commits, self.asked, self.paused = sizes, commits, [], set()

    def committed(self, partitions, timeout):
        at = [(p.topic, p.partition) for p in partitions]
        return [TopicPartition(*where, self.commits.get(where, OFFSET_INVALID)) for where in at]

    def commit(self, offsets, asynchronous):
        self.commits |= {(at.topic, at.partition): at.offset for at in offsets}

    def get_watermark_offsets(self, partition, timeout):
        return 0, self.sizes[partition.topic, partition.partition]

    def offsets_for_times(self, times, timeout):
        found = []
        for t in times:
            first = max(0, -(-t.offset // MINUTE))
            there = first < self.sizes[t.topic, t.partition]
            found.append(TopicPartition(t.topic, t.partition, first if there else OFFSET_END))
        return found

    def assign(self, partitions):
        self.asked = partitions

    def unassign(self):
        self.asked = []

    def pause(self, partitions):
        self.paused |= {(p.topic, p.partition) for p in partitions}

    def consume(self, num_messages, timeout):
        return [
            Message(p.topic, p.partition, p.offset * MINUTE)
            for p in self.asked
            if (p.topic, p.partition) not in self.paused
        ][:num_messages]


@pytest.fixture
def started(tmp_path):
    def start(broker, boot):
        broker.paused = set()
        partitions = [TopicPartition(topic, partition) for topic, partition in broker.sizes]
        found = rewind.starts(broker, broker, partitions, tmp_path / "state" / "last-boot", boot)
        return {(p.topic, p.partition): p.offset for p in found}

    return start


def test_the_first_start_in_a_boot_goes_back_from_when_the_sink_stopped(started):
    """Not from now: the server may have been off for hours."""
    sizes = {("tob", 0): 500, ("tob", 1): 95, ("gaps", 0): 40, ("lifecycle", 0): 10}
    broker = Broker(sizes, {("tob", 0): 90, ("tob", 1): 88, ("gaps", 0): 40})
    # The newest message that was committed is from minute 89, so from minute 74 on
    back = {
        ("tob", 0): 74,
        ("tob", 1): 74,
        ("gaps", 0): 40,  # it has nothing from then
        ("lifecycle", 0): OFFSET_INVALID,  # never committed: from the beginning
    }
    assert started(broker, "two") == back
    # It died before it had stored anything: it goes on from there, and not further back
    assert started(broker, "two") == back
    broker.commits["tob", 0] = 300
    assert started(broker, "two")["tob", 0] == 300  # a restart of the sink alone
    assert started(broker, "three")["tob", 0] == 284  # and the next one of the server


def test_a_first_start_ever_has_nothing_to_go_back_to(started):
    broker = Broker({("tob", 0): 100}, {})
    assert started(broker, "one") == {("tob", 0): OFFSET_INVALID}
    assert broker.commits == {}


def test_after_longer_than_the_topics_keep_a_message_there_is_nothing_to_read_again(started):
    broker = Broker({("tob", 0): 0}, {("tob", 0): 90})
    assert started(broker, "two") == {("tob", 0): 90}


def test_it_does_not_go_on_if_it_cannot_look_up_when_the_sink_stopped(started, monkeypatch):
    broker = Broker({("tob", 0): 100}, {("tob", 0): 90})
    silent = broker.consume
    broker.consume = lambda num_messages, timeout: []
    clock = iter(range(0, 1_000, 20))
    monkeypatch.setattr(rewind.time, "monotonic", lambda: next(clock))
    with pytest.raises(TimeoutError):
        started(broker, "two")
    broker.consume = silent
    assert started(broker, "two") == {("tob", 0): 74}  # the next one tries again


def test_the_kernel_says_which_boot_this_is(tmp_path):
    (tmp_path / "boot_id").write_text("d9e0c1b2-0000\n")
    assert rewind.boot_id(tmp_path / "boot_id") == "d9e0c1b2-0000"
