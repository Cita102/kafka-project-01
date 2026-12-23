# Kafka to MongoDB pipeline

This project copies product view events from a source Kafka cluster into a topic on our own cluster, then stores them in MongoDB with one document per event id. Kafka offsets are committed only after the next system has the data, so either step can be stopped and restarted.

## Flow

```
source Kafka topic  --copy_topic-->  our Kafka topic  --load_mongo-->  MongoDB collection
```

- `copy_topic` reads the source topic and produces each message, with the same key and value, to our topic.
- `load_mongo` reads our topic, parses each message as JSON and upserts it into MongoDB in batches (500 messages by default, or fewer when the topic is idle).

The project was built for a course that provided the source cluster. Its addresses and logins are not in this repository, so the quick start uses a local broker and made-up messages instead.

## Quick start

You need Docker with Compose, and Python (CI uses 3.13). Run everything from the repository root.

1. Install the dependencies.

   ```shell
   python -m venv .venv
   source .venv/bin/activate     # Windows: .venv\Scripts\activate
   pip install -r requirements.txt
   ```

2. Copy `.env.example` to `.env`. Choose a MongoDB password and set it in both `MONGO_ROOT_PASSWORD` and `MONGO_URI`. The Kafka values already match the local broker.

3. Start MongoDB and the local Kafka broker, and give them a few seconds to come up.

   ```shell
   docker compose --profile local-kafka up -d
   ```

4. Send ten sample messages to the topic `product_view_sample`, which plays the role of the source.

   ```shell
   python scripts/send_sample_messages.py
   ```

5. Copy them to our topic. When the log says `Produced 10 messages`, stop it with `Ctrl+C`.

   ```shell
   python -m product_view_pipeline.copy_topic
   ```

6. Load them into MongoDB. When the log says `Stored 10 documents`, stop it with `Ctrl+C`.

   ```shell
   python -m product_view_pipeline.load_mongo
   ```

7. Count the documents. The command asks for the MongoDB password.

   ```shell
   docker compose exec mongodb mongosh project_01 -u root --authenticationDatabase admin --eval "db.product_view.countDocuments()"
   ```

Both steps are long-running and can also run side by side in two terminals, once our topic exists. The sample ids never change, so repeating steps 4 to 7 should leave the count at 10.

To see how far `load_mongo` has read:

```shell
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group project01-mongo-writer
```

`docker compose --profile local-kafka down` removes both containers. The MongoDB data stays in its volume, and the local Kafka data does not.

### Using existing Kafka clusters

Set the `SOURCE_*` and `TARGET_*` variables in `.env` to your brokers, topics and logins, and start only MongoDB with `docker compose up -d`. All settings are listed in `.env.example`.

## Delivery guarantees

Both steps are at-least-once. Auto-commit is off, and the order of work is what protects the data:

- `copy_topic` waits for our cluster to acknowledge a batch, then commits the source offsets. If the acknowledgements do not arrive in time, it stops without committing.
- `load_mongo` writes a batch to MongoDB, then commits. If the write fails, it stops without committing.

A crash between the write and the commit means the batch is read again. In our topic this can leave duplicate messages. In MongoDB it does not create duplicates, because the event `id` is used as `_id` and each write is an upsert that replaces the document with the same id.

## Limits

- If our cluster rejects a message for good, `copy_topic` logs the error but still commits past it, so that message is not copied.
- Events need a unique, non-empty `id`. Events without one all share an empty `_id` and overwrite each other.
- Messages that are not valid JSON are logged and skipped, not kept elsewhere. Valid JSON that is not an object stops `load_mongo` with an error.
- Only the key and value are copied, not the headers or the original timestamp.
- The local broker is a single node without authentication, meant only for trying the project.

## Run against the course cluster

These AKHQ screenshots are from a run on a three-broker cluster, which is not part of this repository. The topic `product_view` has three partitions, each replicated to all three brokers:

![AKHQ: partitions of the topic product_view](docs/images/akhq-topic-product-view.png)

The consumer group of `load_mongo` has read every partition to the end (lag 0):

![AKHQ: offsets and lag of the consumer group project01-mongo-writer](docs/images/akhq-consumer-group.png)

## Structure

```
product_view_pipeline/
  config.py                  settings from environment variables or .env
  copy_topic.py              source Kafka to our Kafka
  load_mongo.py              our Kafka to MongoDB
scripts/
  send_sample_messages.py    made-up messages for the local broker
tests/                       unit tests with fake Kafka and MongoDB clients
docs/images/                 screenshots used above
docker-compose.yml           MongoDB, and an optional local Kafka broker
```

## Tests

```shell
pip install -r requirements-dev.txt
python -m ruff check .
python -m pytest
```

The tests need no Docker, Kafka or MongoDB. They cover the client settings, batching, commit order and upserts.
