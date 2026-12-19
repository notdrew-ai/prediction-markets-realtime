"""Shared Kafka client settings: brokers from the caller, SASL from the environment."""

from __future__ import annotations

import os
from typing import Any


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
