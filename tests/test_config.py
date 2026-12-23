import pytest

from product_view_pipeline import config


def test_plaintext_config_has_no_sasl_settings():
    assert config.source_kafka_config() == {
        "bootstrap.servers": "source:9092",
        "security.protocol": "PLAINTEXT",
    }


def test_sasl_config_uses_the_variables_of_its_own_cluster(monkeypatch):
    monkeypatch.setenv("TARGET_SECURITY_PROTOCOL", "SASL_PLAINTEXT")
    monkeypatch.setenv("TARGET_SASL_MECHANISM", "PLAIN")
    monkeypatch.setenv("TARGET_SASL_USERNAME", "user")
    monkeypatch.setenv("TARGET_SASL_PASSWORD", "placeholder")

    assert config.target_kafka_config() == {
        "bootstrap.servers": "target:9092",
        "security.protocol": "SASL_PLAINTEXT",
        "sasl.mechanism": "PLAIN",
        "sasl.username": "user",
        "sasl.password": "placeholder",
    }


def test_missing_variable_is_named_in_the_error(monkeypatch):
    monkeypatch.delenv("SOURCE_BOOTSTRAP_SERVERS")
    with pytest.raises(RuntimeError, match="SOURCE_BOOTSTRAP_SERVERS"):
        config.source_kafka_config()
