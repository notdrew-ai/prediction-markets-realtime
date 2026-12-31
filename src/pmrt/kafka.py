"""Shared Kafka client settings: brokers from the caller, SASL from the environment."""

from __future__ import annotations

import os
from collections.abc import Iterable
from typing import Any

# How docker/redpanda/start.sh makes the derived topics on a fresh host. They're a buffer in
# front of ClickHouse, which keeps the rows: 12 hours outlasts a night's sink outage.
DERIVED_PARTITIONS = 4
DERIVED_CONFIG = {
    "retention.ms": "43200000",
    "max.message.bytes": "4194304",
    "compression.type": "producer",
}


def client_config(brokers: str, **extra: Any) -> dict[str, Any]:
    """librdkafka settings for ``brokers``, logging in with SASL/SCRAM when
    ``KAFKA_SASL_USERNAME`` is set (the password comes from ``KAFKA_SASL_PASSWORD``)."""
    config: dict[str, Any] = {"bootstrap.servers": brokers}
    username = os.environ.get("KAFKA_SASL_USERNAME")
    if username:
        config |= {
            "security.protocol": "SASL_PLAINTEXT",
            "sasl.mechanism": os.environ.get("KAFKA_SASL_MECHANISM", "SCRAM-SHA-256"),
            "sasl.username": username,
            "sasl.password": os.environ.get("KAFKA_SASL_PASSWORD", ""),
        }
    return config | extra


def not_stored(error: Any, message: Any) -> str | None:
    """Why the broker may not have a message, from its delivery report. None: it has it.

    A message without an error isn't always there. With several on their way, the broker can refuse the
    first ones and take a later one, when it has only just started. librdkafka takes that one's success for
    all of them, and reports the others as delivered, only without an offset
    (https://github.com/confluentinc/librdkafka/issues/5728, ADR 0041)."""
    if error is not None:
        return str(error)
    return "reported as delivered, but without an offset" if message.offset() is None else None


def ensure_topics(brokers: str, topics: Iterable[str], *, timeout_s: float = 60.0) -> list[str]:
    """Create the derived topics the broker doesn't have yet, and set the retention of those
    it has; returns the ones it changed.

    The broker's start script makes every topic on a fresh host, but a deploy that adds or
    changes one doesn't restart a broker that's running. So the services that write and
    read the derived topics check them when they start."""
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import (
        AdminClient,
        AlterConfigOpType,
        ConfigEntry,
        ConfigResource,
        NewTopic,
        ResourceType,
    )

    topics = list(topics)
    admin = AdminClient(client_config(brokers))
    existing = admin.list_topics(timeout=timeout_s).topics
    missing = [
        NewTopic(topic, num_partitions=DERIVED_PARTITIONS, replication_factor=1, config=DERIVED_CONFIG)
        for topic in topics
        if topic not in existing
    ]
    changed = []
    for topic, result in (admin.create_topics(missing) if missing else {}).items():
        try:
            result.result(timeout=timeout_s)
            changed.append(topic)
        except KafkaException as exc:  # another service that started at the same time made it
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise

    present = [ConfigResource(ResourceType.TOPIC, topic) for topic in topics if topic in existing]
    keep = DERIVED_CONFIG["retention.ms"]
    alter = [
        ConfigResource(
            ResourceType.TOPIC,
            resource.name,
            incremental_configs=[
                ConfigEntry("retention.ms", keep, incremental_operation=AlterConfigOpType.SET)
            ],
        )
        for resource, result in (admin.describe_configs(present) if present else {}).items()
        if result.result(timeout=timeout_s)["retention.ms"].value != keep
    ]
    for resource, result in (admin.incremental_alter_configs(alter) if alter else {}).items():
        result.result(timeout=timeout_s)
        changed.append(resource.name)
    return changed
