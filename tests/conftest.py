"""Fakes for the Kafka and MongoDB clients. They share one list that records the order of calls."""
import os

# config.py needs a URI at import time. Set here so the tests never use the one in a local .env.
os.environ["MONGO_URI"] = "mongodb://unused.invalid"

import pytest

from product_view_pipeline import config


class FakeMessage:
    def __init__(self, value, key=None, offset=0):
        self._value, self._key, self._offset = value, key, offset

    def value(self):
        return self._value

    def key(self):
        return self._key

    def topic(self):
        return "topic"

    def partition(self):
        return 0

    def offset(self):
        return self._offset

    def error(self):
        return None


class FakeConsumer:
    """Returns the scripted poll results, then raises KeyboardInterrupt like Ctrl+C."""

    def __init__(self, polls, calls):
        self.polls, self.calls = list(polls), calls
        self.conf = None

    def subscribe(self, topics):
        self.topics = topics

    def poll(self, timeout):
        if not self.polls:
            raise KeyboardInterrupt
        return self.polls.pop(0)

    def commit(self, asynchronous=True):
        self.calls.append("commit" if not asynchronous else "async commit")

    def close(self):
        self.calls.append("close")


@pytest.fixture
def calls():
    return []


@pytest.fixture
def fake_consumer(monkeypatch, calls):
    """Replace the Consumer class of a pipeline module with a scripted fake."""

    def install(module, polls):
        consumer = FakeConsumer(polls, calls)

        def create(conf):
            consumer.conf = conf
            return consumer

        monkeypatch.setattr(module, "Consumer", create)
        return consumer

    return install


@pytest.fixture(autouse=True)
def settings(monkeypatch):
    """Fixed settings, whatever the local .env contains."""
    for prefix in ("SOURCE", "TARGET"):
        monkeypatch.setenv(f"{prefix}_BOOTSTRAP_SERVERS", f"{prefix.lower()}:9092")
        monkeypatch.setenv(f"{prefix}_SECURITY_PROTOCOL", "PLAINTEXT")
    monkeypatch.setattr(config, "SOURCE_TOPIC", "source-topic")
    monkeypatch.setattr(config, "TARGET_TOPIC", "target-topic")
    monkeypatch.setattr(config, "BATCH_SIZE", 2)
