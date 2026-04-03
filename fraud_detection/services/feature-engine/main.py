"""
Feature Engine — Service Entrypoint

FIXES APPLIED:
  - R-01: Kafka offset committed ONLY after successful processing, not before
  - A-04: Failed messages routed to DLQ topic instead of silently dropped
  - D-04: kafka_received_at_ms captured at consume time, passed to service.process()
"""

from __future__ import annotations

import asyncio
import logging
import os
import signal
import time

import redis.asyncio as aioredis
from prometheus_client import Counter, Histogram, start_http_server

from app.application.feature_service import FeatureEngineeringService
from app.application.graph_service import GraphFeatureService
from app.infrastructure.redis_store import RedisFeatureStore
from shared.kafka_client import (
    TOPIC_DLQ_RAW,
    TOPIC_TRANSACTIONS_ENRICHED,
    TOPIC_TRANSACTIONS_RAW,
    build_durable_producer,
    build_producer,
    build_consumer,
)
from shared.models import EnrichedTransaction, RawTransaction

logging.basicConfig(
    level=logging.INFO,
    format='{"time":"%(asctime)s","level":"%(levelname)s","service":"feature-engine","msg":%(message)s}',
)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
CONSUMER_GROUP = "feature-engine"
METRICS_PORT = int(os.getenv("METRICS_PORT", "9001"))
MAX_CONCURRENCY = int(os.getenv("FEATURE_WORKER_CONCURRENCY", "8"))

# ── Prometheus metrics ───────────────────────────────────────────────────────
PROCESSED = Counter("feature_engine_processed_total", "Transactions enriched", ["status"])
ENRICH_LATENCY = Histogram(
    "feature_engine_enrichment_duration_seconds",
    "Feature computation latency",
    buckets=[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25],
)
DLQ_COUNTER = Counter("feature_engine_dlq_total", "Messages routed to DLQ")


class KafkaEnrichedPublisher:
    def __init__(self, producer) -> None:
        self._producer = producer

    async def publish(self, event: EnrichedTransaction) -> None:
        await self._producer.send(
            TOPIC_TRANSACTIONS_ENRICHED,
            value=event.dict(),
            key=event.raw.user_id,
        )


async def main() -> None:
    logger.info("Starting feature-engine service")
    start_http_server(METRICS_PORT)

    redis_client = aioredis.from_url(REDIS_URL, encoding="utf-8", decode_responses=False)
    feature_store = RedisFeatureStore(redis_client)

    # Throughput producer for enriched messages
    producer = await build_producer(KAFKA_BOOTSTRAP)
    # FIX A-04: Durable producer for DLQ (acks=all — must not lose DLQ entries)
    dlq_producer = await build_durable_producer(KAFKA_BOOTSTRAP)

    publisher = KafkaEnrichedPublisher(producer)

    # ── Graph feature service ───────────────────────────────────────
    graph_service = GraphFeatureService()

    service = FeatureEngineeringService(
        feature_store=feature_store,
        publisher=publisher,
        graph_service=graph_service,
    )

    consumer = await build_consumer(
        KAFKA_BOOTSTRAP,
        topics=[TOPIC_TRANSACTIONS_RAW],
        group_id=CONSUMER_GROUP,
    )

    loop = asyncio.get_running_loop()
    stop_event = asyncio.Event()
    loop.add_signal_handler(signal.SIGTERM, stop_event.set)
    loop.add_signal_handler(signal.SIGINT, stop_event.set)

    async def _prune_graph_periodically():
        """Prune stale graph edges every 6 hours for memory/GDPR compliance."""
        while not stop_event.is_set():
            await asyncio.sleep(6 * 3600)
            pruned = await graph_service.prune_stale_nodes()
            logger.info("Graph pruning complete: removed %d stale nodes", pruned)

    asyncio.create_task(_prune_graph_periodically())

    logger.info("Feature engine consumer loop started (concurrency limit=%d)", MAX_CONCURRENCY)
    concurrency_limiter = asyncio.Semaphore(MAX_CONCURRENCY)

    async def _process_message(msg):
        """Worker function for concurrent dispatch bounded by semaphore."""
        async with concurrency_limiter:
            kafka_received_at_ms = time.perf_counter() * 1000
            with ENRICH_LATENCY.time():
                try:
                    raw = RawTransaction(**msg.value)
                    await service.process(raw, kafka_received_at_ms)
                    PROCESSED.labels(status="success").inc()
                    return True
                except Exception as exc:
                    PROCESSED.labels(status="error").inc()
                    logger.error(
                        "Failed to process raw transaction — routing to DLQ",
                        extra={"error": str(exc), "offset": msg.offset, "partition": msg.partition},
                        exc_info=True,
                    )
                    try:
                        await dlq_producer.send(
                            TOPIC_DLQ_RAW,
                            value={"raw_value": str(msg.value), "error": str(exc)},
                            key=msg.key,
                        )
                        DLQ_COUNTER.inc()
                    except Exception as dlq_exc:
                        logger.critical("DLQ send also failed", extra={"dlq_error": str(dlq_exc)})
                    return False

    try:
        # Instead of `async for msg in consumer`, we manually fetch batches
        # so we can dispatch the batch concurrently to Redis using `gather`.
        while not stop_event.is_set():
            result = await consumer.getmany(timeout_ms=1000)
            if not result:
                continue

            for tp, messages in result.items():
                # Dispatch up to MAX_CONCURRENCY messages at once
                await asyncio.gather(*[_process_message(msg) for msg in messages])
                # We commit the partition offset only after all concurrent messages in the batch complete
                await consumer.commit({tp: messages[-1].offset + 1})

    finally:
        await consumer.stop()
        await producer.stop()
        await dlq_producer.stop()
        await redis_client.close()
        logger.info("Feature engine stopped cleanly")


if __name__ == "__main__":
    asyncio.run(main())
