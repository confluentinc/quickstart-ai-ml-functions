"""Network problems (blocked port 9092, HTTPS-inspecting proxies) become plain messages, not tracebacks."""

import re

import pytest
from confluent_kafka import KafkaError, KafkaException

from scripts.lab4 import stream

CREDS = {"bootstrap_servers": "pkc-test.confluent.cloud:9092"}


class TimedOutConsumer:
    def get_watermark_offsets(self, *_args, **_kwargs):
        raise KafkaException(KafkaError(KafkaError._TIMED_OUT))


def test_blocked_kafka_is_a_plain_runtime_error():
    with pytest.raises(RuntimeError, match=r"Can't reach Kafka at pkc-test\.confluent\.cloud:9092"):
        stream.watermarks(TimedOutConsumer(), stream.TOPIC, CREDS)


class BadKeyConsumer:
    def get_watermark_offsets(self, *_args, **_kwargs):
        raise KafkaException(KafkaError(KafkaError._AUTHENTICATION))


def test_a_bad_key_is_not_blamed_on_the_network():
    with pytest.raises(RuntimeError) as e:
        stream.watermarks(BadKeyConsumer(), stream.TOPIC, CREDS)
    assert "Kafka error on transformer_readings" in str(e.value)
    assert "network" not in str(e.value)


class FakeRegistry:
    def __init__(self, error):
        self.error = error

    def get_latest_version(self, _subject):
        raise self.error


@pytest.mark.parametrize(
    ("status", "expected"),
    [(404, "No schema found"), (401, "Schema Registry error (401)"), (None, "Couldn't reach Schema Registry")],
)
def test_schema_registry_errors_say_what_happened(monkeypatch, status, expected):
    from confluent_kafka.schema_registry.error import SchemaRegistryError

    error = SchemaRegistryError(status, 0, "boom") if status else ConnectionError("certificate verify failed")
    monkeypatch.setattr(stream, "SchemaRegistryClient", lambda _conf: FakeRegistry(error))
    creds = {"schema_registry_url": "https://sr", "schema_registry_api_key": "k", "schema_registry_api_secret": "s"}
    with pytest.raises(RuntimeError, match=re.escape(expected)):
        stream.ReadingPublisher(creds)
