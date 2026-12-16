"""Kafka and Schema Registry helpers for Lab 7 (connection settings, plain-English errors, sending a review)."""

from __future__ import annotations

import logging
import time
import uuid
from datetime import datetime, timezone
from typing import Any

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from scripts.common.terraform import extract_kafka_credentials, get_project_root

logger = logging.getLogger(__name__)

REVIEWS = "product_reviews"
SCORED = "review_sentiment"
ALERTS = "aspect_alerts"
LLM = "review_sentiment_llm"
DEPLOY_HINT = "Nothing deployed yet. Run: uv run deploy lab7"

# Kafka errors that mean "no connection" (blocked port, VPN, firewall), not a bad key or a missing topic
UNREACHABLE = (KafkaError._ALL_BROKERS_DOWN, KafkaError._TIMED_OUT, KafkaError._TRANSPORT)


def quiet_logs() -> None:
    """The shared Terraform helper logs every step at INFO/WARNING; attendees don't need it."""
    logging.getLogger("scripts.common.terraform").setLevel(logging.ERROR)


def credentials() -> dict[str, str]:
    """Kafka and Schema Registry credentials from the deployed Terraform state."""
    quiet_logs()
    try:
        return extract_kafka_credentials("terraform", get_project_root())
    except FileNotFoundError:
        raise RuntimeError(DEPLOY_HINT) from None


def kafka_conf(creds: dict[str, str]) -> dict[str, Any]:
    return {
        "bootstrap.servers": creds["bootstrap_servers"],
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": creds["kafka_api_key"],
        "sasl.password": creds["kafka_api_secret"],
        "log_level": 3,  # librdkafka: errors only; keeps the attendee's terminal readable
    }


def schema_registry(creds: dict[str, str]) -> SchemaRegistryClient:
    return SchemaRegistryClient(
        {
            "url": creds["schema_registry_url"],
            "basic.auth.user.info": f"{creds['schema_registry_api_key']}:{creds['schema_registry_api_secret']}",
        }
    )


def end_offset(topic: str, creds: dict[str, str]) -> int:
    """How many records the topic holds (0 if it doesn't exist yet). A plain RuntimeError if Kafka can't be reached."""
    consumer = Consumer({**kafka_conf(creds), "group.id": "lab7-offset-check", "enable.auto.commit": False})
    try:
        return consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=15)[1]
    except KafkaException as e:
        err = e.args[0]
        if err.code() in UNREACHABLE:
            raise RuntimeError(
                f"Can't reach Kafka at {creds['bootstrap_servers']} ({err.str()}).\n"
                "  Port 9092 may be blocked. On a company network or VPN? Try another network."
            ) from e
        if err.code() in (KafkaError.UNKNOWN_TOPIC_OR_PART, KafkaError._UNKNOWN_PARTITION):  # not created yet
            return 0
        raise RuntimeError(f"Kafka error on {topic}: {err.str()}") from e
    finally:
        consumer.close()


class ReviewSender:
    """Sends one review to `product_reviews`, with the schema Flink registered for the table."""

    def __init__(self, creds: dict[str, str]):
        sr = schema_registry(creds)
        subject = f"{REVIEWS}-value"
        try:
            schema_str = sr.get_latest_version(subject).schema.schema_str
        except Exception as e:
            status = getattr(e, "http_status_code", None)
            if status == 404:
                raise RuntimeError(f"No schema found for '{subject}'. {DEPLOY_HINT}") from e
            if status is not None:  # Schema Registry answered (e.g. 401/403/5xx): its own message says why
                raise RuntimeError(f"Schema Registry error ({status}): {e}") from e
            raise RuntimeError(
                f"Couldn't reach Schema Registry: {e}\n  On a company network or VPN? Try another network."
            ) from e
        self._serializer = AvroSerializer(
            sr, schema_str, conf={"auto.register.schemas": False, "use.latest.version": True}
        )
        self._producer = Producer({**kafka_conf(creds), "linger.ms": 0, "enable.idempotence": True})

    def warm_up(self) -> None:
        """Connect to the broker now, so the first review sent isn't slowed by the connection set-up."""
        self._producer.list_topics(REVIEWS, timeout=15)

    def send(self, text: str, product: str, platform: str = "web store") -> dict[str, Any]:
        """Send `text` as a simulated review of `product`; returns its id and send time (epoch ms)."""
        sent_ms = int(time.time() * 1000)
        record = {
            "review_id": str(uuid.uuid4()),
            "product": product,
            "platform": platform,
            "posted_at": datetime.fromtimestamp(sent_ms / 1000, tz=timezone.utc),
            "review": text,
            "simulated": True,
        }
        errors: list[str] = []

        def on_delivery(err: Any, _msg: Any) -> None:
            if err:
                errors.append(str(err))

        self._producer.produce(
            topic=REVIEWS,
            value=self._serializer(record, SerializationContext(REVIEWS, MessageField.VALUE)),
            timestamp=sent_ms,
            on_delivery=on_delivery,
        )
        if self._producer.flush(15) > 0:
            raise RuntimeError("Kafka didn't confirm the review in 15 s. Is your network blocking port 9092?")
        if errors:
            raise RuntimeError(f"Kafka refused the review: {errors[0]}")
        return {"review_id": record["review_id"], "sent_ms": sent_ms}
