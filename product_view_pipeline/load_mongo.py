"""Read messages from our Kafka topic and store them in MongoDB."""
import json
import logging

from confluent_kafka import Consumer, KafkaError
from pymongo import MongoClient, ReplaceOne

from product_view_pipeline import config

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("load_mongo")


def to_document(raw):
    """Parse one Kafka message into a Mongo document, using the log id as _id."""
    doc = json.loads(raw)
    doc["_id"] = doc.get("id") or doc.get("_id")
    return doc


def write_batch(collection, docs):
    # Upsert on _id so re-reading the same messages never creates duplicates.
    collection.bulk_write([ReplaceOne({"_id": d["_id"]}, d, upsert=True) for d in docs], ordered=False)


def main():
    consumer = Consumer({
        **config.target_kafka_config(),
        "group.id": config.TARGET_GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    collection = MongoClient(config.MONGO_URI)[config.MONGO_DB][config.MONGO_COLLECTION]
    consumer.subscribe([config.TARGET_TOPIC])

    batch, stored, skipped = [], 0, 0

    def flush():
        nonlocal batch, stored
        if not batch:
            return
        write_batch(collection, batch)
        consumer.commit(asynchronous=False)  # commit only after MongoDB has the data
        stored += len(batch)
        batch = []
        log.info("Stored %d documents", stored)

    log.info("Reading %s -> MongoDB %s.%s", config.TARGET_TOPIC, config.MONGO_DB, config.MONGO_COLLECTION)
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                flush()  # idle: write whatever is pending
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise RuntimeError(msg.error())

            try:
                batch.append(to_document(msg.value()))
            except (ValueError, TypeError):
                skipped += 1
                log.warning("Skipping invalid message at %s[%d]@%d", msg.topic(), msg.partition(), msg.offset())
                continue
            if len(batch) >= config.BATCH_SIZE:
                flush()
    except KeyboardInterrupt:
        log.info("Stopping...")
    finally:
        flush()
        consumer.close()
        log.info("Total stored: %d (skipped invalid: %d)", stored, skipped)


if __name__ == "__main__":
    main()
