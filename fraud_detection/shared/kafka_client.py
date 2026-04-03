"""
Shared Kafka client factory and topic configuration.

Centralises producer/consumer construction so all services use identical
serialisation, compression, and reliability settings.

FIXES APPLIED:
  - P-01: Separate producer builders for high-TPS ingestion vs. durable alert publishing.
          Ingestion: acks=1, linger_ms=2 (throughput-optimised, leader-ack only).
          Alert/Durable: acks=all, linger_ms=0 (immediate, ISR-durable).
"""

from __future__ import annotations

import json
import logging
import os
from typing import Any

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Topic constants — single source of truth shared across services
# ---------------------------------------------------------------------------
TOPIC_TRANSACTIONS_RAW = "transactions.raw"
TOPIC_TRANSACTIONS_ENRICHED = "transactions.enriched"
TOPIC_SCORES = "scores.persisted"
TOPIC_ALERTS = "alerts"
TOPIC_DLQ_RAW = "transactions.raw.dlq"
TOPIC_DLQ_ENRICHED = "transactions.enriched.dlq"

# 10k TPS REFACTOR: Scaled partitions up to 30
PARTITION_COUNT = int(os.getenv("KAFKA_PARTITION_COUNT", "30"))


def _serialize(obj: Any) -> bytes:
    """JSON serialiser for Kafka producer values."""
    return json.dumps(obj, default=str).encode("utf-8")


def _deserialize(data: bytes) -> Any:
    """JSON deserialiser for Kafka consumer values."""
    return json.loads(data.decode("utf-8"))


async def build_producer(bootstrap_servers: str) -> AIOKafkaProducer:
    """
    High-throughput producer for the ingestion hot path.

    FIX P-01: Uses acks=1 (leader-only acknowledgement) for minimal latency.
    Suitable for the ingestion → raw topic path where throughput matters more
    than ISR-level durability. The Kafka replication factor provides redundancy.

    Trade-off: If the leader crashes between ack and ISR sync, up to linger_ms
    of messages can be lost. Acceptable for ingestion; not for alert publishing.
    """
    producer = AIOKafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=_serialize,
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks=1,                # FIX P-01: leader-only for throughput
        compression_type="lz4",
        # 10k TPS REFACTOR: batch size doubled to 128KB
        max_batch_size=131072,
        linger_ms=2,           # FIX P-01: reduced from 5ms
        request_timeout_ms=10_000,
        retry_backoff_ms=100,
        max_request_size=5_242_880,
    )
    await producer.start()
    logger.info("Kafka throughput producer started (bootstrap=%s)", bootstrap_servers)
    return producer


async def build_durable_producer(bootstrap_servers: str) -> AIOKafkaProducer:
    """
    Durable producer for low-volume, high-importance messages (alerts, DLQ).

    FIX P-01: Uses acks=all and linger_ms=0 so every alert is replicated to
    all in-sync replicas before the caller returns. No batching delay.

    Use this producer for: fraud_alerts topic, DLQ topics.
    Do NOT use for high-TPS ingestion paths — the ISR round-trip adds latency.
    """
    producer = AIOKafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=_serialize,
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",            # ISR-level durability
        compression_type="lz4",
        linger_ms=0,           # No batching delay — send immediately
        request_timeout_ms=10_000,
        retry_backoff_ms=100,
        enable_idempotence=True,  # Exactly-once semantics for alert topic
    )
    await producer.start()
    logger.info("Kafka durable producer started (bootstrap=%s, acks=all)", bootstrap_servers)
    return producer


async def build_consumer(
    bootstrap_servers: str,
    topics: list[str],
    group_id: str,
    auto_offset_reset: str = "earliest",
) -> AIOKafkaConsumer:
    """
    Construct and start an AIOKafkaConsumer.

    Settings chosen for reliable at-least-once processing:
    - enable_auto_commit=False: manual offset commits after processing.
    - max_poll_records=200: bounded batch per poll cycle. (10k TPS REFACTOR: doubled)
    - session_timeout_ms: 30s — allows time for slower scoring batches.
    - heartbeat_interval_ms: 10s — keeps group membership alive.
    - fetch_min_bytes=65536: reduces roundtrips under high load.
    """
    consumer = AIOKafkaConsumer(
        *topics,
        bootstrap_servers=bootstrap_servers,
        group_id=group_id,
        value_deserializer=_deserialize,
        auto_offset_reset=auto_offset_reset,
        enable_auto_commit=False,
        max_poll_records=200,    # 10k TPS REFACTOR: higher throughput
        session_timeout_ms=30_000,
        heartbeat_interval_ms=10_000,
        fetch_min_bytes=65536,   # 10k TPS REFACTOR: wait for more data vs spinning
        fetch_max_bytes=1_048_576,
    )
    await consumer.start()
    logger.info(
        "Kafka consumer started (group=%s, topics=%s, bootstrap=%s)",
        group_id, topics, bootstrap_servers,
    )
    return consumer
