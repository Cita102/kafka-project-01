"""Settings for project_01, read from environment variables (see .env.example)."""
import os

from dotenv import load_dotenv

load_dotenv()


def _env(name, default=None):
    value = os.getenv(name, default)
    if value is None:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


def _kafka_client_config(prefix):
    """Build a confluent-kafka client config from <PREFIX>_* env vars."""
    conf = {
        "bootstrap.servers": _env(f"{prefix}_BOOTSTRAP_SERVERS"),
        "security.protocol": _env(f"{prefix}_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
    }
    if conf["security.protocol"].startswith("SASL"):
        conf.update({
            "sasl.mechanism": _env(f"{prefix}_SASL_MECHANISM", "PLAIN"),
            "sasl.username": _env(f"{prefix}_SASL_USERNAME"),
            "sasl.password": _env(f"{prefix}_SASL_PASSWORD"),
        })
    return conf



# Source Kafka cluster (provided by the course) -- read only, only needed by producer.py
def source_kafka_config():
    return _kafka_client_config("SOURCE")


SOURCE_TOPIC = _env("SOURCE_TOPIC", "product_view")
SOURCE_GROUP_ID = _env("SOURCE_GROUP_ID", "project01-source-reader")


# Our own Kafka cluster (docker compose in ../00-setup/kafka)
def target_kafka_config():
    return _kafka_client_config("TARGET")


TARGET_TOPIC = _env("TARGET_TOPIC", "product_view")
TARGET_GROUP_ID = _env("TARGET_GROUP_ID", "project01-mongo-writer")

# MongoDB
MONGO_URI = _env("MONGO_URI", "mongodb://root:UnigapMongo%402024@localhost:27018/?authSource=admin")
MONGO_DB = _env("MONGO_DB", "project_01")
MONGO_COLLECTION = _env("MONGO_COLLECTION", "product_view")

BATCH_SIZE = int(_env("BATCH_SIZE", "500"))
