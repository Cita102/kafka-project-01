"""Send made-up messages to the local Kafka broker, to try the pipeline without a real source.

The address is fixed to the broker from docker-compose.yml and no .env is read, so this
script cannot write to the real source cluster by mistake. The ids are always the same:
running it twice must not create more documents in MongoDB.
"""
import json
import sys

from confluent_kafka import Producer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "product_view_sample"
MESSAGE_COUNT = 10


def sample_messages():
    """Only "id" matters to the pipeline; the other fields are invented."""
    return [{"id": f"sample-{n:03d}", "product_id": 1000 + n, "sample": True} for n in range(1, MESSAGE_COUNT + 1)]


def main():
    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
    errors = []

    def on_delivery(err, msg):
        if err is not None:
            errors.append(err)

    for message in sample_messages():
        producer.produce(TOPIC, key=message["id"], value=json.dumps(message), on_delivery=on_delivery)
    if producer.flush(15) > 0 or errors:
        sys.exit(f"Could not deliver every message to {BOOTSTRAP_SERVERS}. Is the local broker running?")
    print(f"Sent {MESSAGE_COUNT} sample messages to {TOPIC}")


if __name__ == "__main__":
    main()
