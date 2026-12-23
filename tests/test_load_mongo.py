import pytest
from conftest import FakeMessage
from pymongo import ReplaceOne

from product_view_pipeline import config, load_mongo


class FakeCollection:
    def __init__(self, calls, error=None):
        self.calls, self.error = calls, error
        self.ordered = None

    def bulk_write(self, operations, ordered):
        if self.error:
            raise self.error
        self.ordered = ordered
        self.calls.append(operations)


def upsert(doc_id):
    return ReplaceOne({"_id": doc_id}, {"id": doc_id, "_id": doc_id}, upsert=True)


@pytest.fixture
def use_collection(monkeypatch):
    def install(collection):
        monkeypatch.setattr(
            load_mongo, "MongoClient", lambda uri: {config.MONGO_DB: {config.MONGO_COLLECTION: collection}}
        )

    return install


def test_document_uses_the_log_id_as_mongo_id():
    assert load_mongo.to_document(b'{"id": "a", "product_id": 1}') == {"_id": "a", "id": "a", "product_id": 1}


def test_write_batch_upserts_by_id(calls):
    collection = FakeCollection(calls)
    load_mongo.write_batch(collection, [{"id": "a", "_id": "a"}, {"id": "b", "_id": "b"}])
    assert calls == [[upsert("a"), upsert("b")]]
    assert collection.ordered is False


def test_offsets_are_committed_after_each_batch_is_stored(fake_consumer, use_collection, calls):
    consumer = fake_consumer(load_mongo, [FakeMessage(b'{"id": "%d"}' % n) for n in (1, 2, 3)])
    use_collection(FakeCollection(calls))

    load_mongo.main()

    assert consumer.conf["enable.auto.commit"] is False
    assert consumer.topics == ["target-topic"]
    assert calls == [[upsert("1"), upsert("2")], "commit", [upsert("3")], "commit", "close"]


def test_incomplete_batch_is_stored_when_the_topic_is_idle(fake_consumer, use_collection, calls):
    fake_consumer(load_mongo, [FakeMessage(b'{"id": "1"}'), None, FakeMessage(b'{"id": "2"}')])
    use_collection(FakeCollection(calls))

    load_mongo.main()

    assert calls == [[upsert("1")], "commit", [upsert("2")], "commit", "close"]


def test_no_commit_when_mongodb_fails(fake_consumer, use_collection, calls):
    fake_consumer(load_mongo, [FakeMessage(b'{"id": "1"}'), FakeMessage(b'{"id": "2"}')])
    use_collection(FakeCollection(calls, error=ConnectionError("MongoDB is down")))

    with pytest.raises(ConnectionError):
        load_mongo.main()

    assert "commit" not in calls


def test_invalid_json_is_skipped(fake_consumer, use_collection, calls):
    fake_consumer(load_mongo, [FakeMessage(b"not json"), FakeMessage(None), FakeMessage(b'{"id": "1"}')])
    use_collection(FakeCollection(calls))

    load_mongo.main()

    assert calls == [[upsert("1")], "commit", "close"]
