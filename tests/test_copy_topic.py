import pytest
from conftest import FakeMessage

from product_view_pipeline import copy_topic


class FakeProducer:
    def __init__(self, calls, undelivered=0):
        self.calls, self.undelivered = calls, undelivered

    def produce(self, topic, key, value, on_delivery):
        self.calls.append(("produce", topic, key, value))

    def poll(self, timeout):
        pass

    def flush(self, timeout):
        self.calls.append("flush")
        return self.undelivered


def test_source_offsets_are_committed_after_each_flushed_batch(monkeypatch, fake_consumer, calls):
    consumer = fake_consumer(copy_topic, [FakeMessage(b"1", b"a"), FakeMessage(b"2", b"b"), FakeMessage(b"3", b"c")])
    monkeypatch.setattr(copy_topic, "Producer", lambda conf: FakeProducer(calls))

    copy_topic.main()

    assert consumer.conf["enable.auto.commit"] is False
    assert consumer.topics == ["source-topic"]
    assert calls == [
        ("produce", "target-topic", b"a", b"1"),
        ("produce", "target-topic", b"b", b"2"),
        "flush",
        "commit",
        ("produce", "target-topic", b"c", b"3"),
        "flush",  # the incomplete batch is flushed on shutdown
        "commit",
        "close",
    ]


def test_no_commit_when_acks_time_out(monkeypatch, fake_consumer, calls):
    fake_consumer(copy_topic, [FakeMessage(b"1"), FakeMessage(b"2")])
    monkeypatch.setattr(copy_topic, "Producer", lambda conf: FakeProducer(calls, undelivered=1))

    with pytest.raises(RuntimeError, match="Timed out"):
        copy_topic.main()

    assert "flush" in calls
    assert "commit" not in calls
