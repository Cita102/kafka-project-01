"""Read messages from the source Kafka cluster and produce them to our own Kafka topic."""
import logging

from confluent_kafka import Consumer, KafkaError, Producer

from product_view_pipeline import config

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("copy_topic")


def main():
    consumer = Consumer({
        **config.source_kafka_config(),
        "group.id": config.SOURCE_GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    producer = Producer({**config.target_kafka_config(), "enable.idempotence": True, "linger.ms": 50})
    consumer.subscribe([config.SOURCE_TOPIC])

    sent, pending = 0, 0

    def on_delivery(err, msg):
        if err is not None:
            log.error("Delivery failed: %s", err)

    def flush():
        nonlocal pending
        if not pending:
            return
        # Only commit the source offsets once our own cluster has acked the data.
        if producer.flush(30) > 0:
            raise RuntimeError("Timed out waiting for delivery acks")
        consumer.commit(asynchronous=False)
        pending = 0
        log.info("Produced %d messages", sent)

    log.info("Reading %s -> writing %s", config.SOURCE_TOPIC, config.TARGET_TOPIC)
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                flush()  # idle: acknowledge whatever is pending
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise RuntimeError(msg.error())

            producer.produce(config.TARGET_TOPIC, key=msg.key(), value=msg.value(), on_delivery=on_delivery)
            producer.poll(0)
            sent += 1
            pending += 1
            if pending >= config.BATCH_SIZE:
                flush()
    except KeyboardInterrupt:
        log.info("Stopping...")
    finally:
        flush()
        consumer.close()
        log.info("Total produced: %d", sent)


if __name__ == "__main__":
    main()
