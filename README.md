# Project 01: Kafka -> Kafka -> MongoDB

```
source Kafka (provided)  --producer.py-->  our Kafka (topic product_view)  --consumer.py-->  MongoDB
```

- `producer.py` reads the provided source topic and re-produces every message into a topic on our own Kafka cluster
  (`../00-setup/kafka`). Source offsets are committed only after our cluster has acknowledged the messages.
- `consumer.py` reads that topic and writes the messages to MongoDB in batches. Each document uses the log `id` as
  `_id` and is upserted, so re-reading never creates duplicates. Kafka offsets are committed only after MongoDB has the
  data (at-least-once delivery + idempotent writes).
- `config.py` loads all settings from environment variables / `.env`.

## 1. Prerequisites

```shell
# Kafka cluster + akhq (see ../00-setup/kafka/README.md)
docker network create streaming-network --driver bridge
(cd ../00-setup/kafka && docker compose up -d)

# MongoDB: create .env first (see 2. Install), docker compose reads MONGO_ROOT_PASSWORD from it
# (published on host port 27018, because 27017 is often taken by a local mongod)
docker compose up -d
```

## 2. Install

```shell
python -m venv .venv
.venv\Scripts\activate        # Linux/macOS: source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env          # then fill in SOURCE_*, TARGET_* and the MongoDB password
```

`.env` is ignored by git. Never commit it.

Check connectivity to the source brokers with `telnet HOST PORT` before running.

## 3. Run

Terminal 1: source Kafka -> our Kafka

```shell
python producer.py
```

Terminal 2: our Kafka -> MongoDB

```shell
python consumer.py
```

Stop either one with `Ctrl+C`; it flushes and commits before exiting.

## 4. Verify

- akhq: http://localhost:8180 -> topic `product_view` (message count) and consumer group `project01-mongo-writer` (lag 0).
- MongoDB:

```shell
docker exec mongodb sh -c 'mongosh -u root -p "$MONGO_INITDB_ROOT_PASSWORD" --authenticationDatabase admin \
  --eval "db.getSiblingDB(\"project_01\").product_view.countDocuments()"'
```
