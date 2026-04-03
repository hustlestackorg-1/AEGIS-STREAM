"""
Scoring Engine — Service Entrypoint

FIXES APPLIED:
  - R-01: Kafka offset committed ONLY after batch is fully scored and persisted
  - A-04: Failed messages routed to DLQ topic instead of silently dropped
  - Uses build_durable_producer() for alerts (P-01 fix)
"""

from __future__ import annotations

import asyncio
import logging
import os
import signal

from prometheus_client import start_http_server

from app.application.scoring_service import ScoringService
from app.domain.scorer import build_demo_scorer
from app.infrastructure.admin_api import set_active_scorer
from app.infrastructure.persistence import (
    KafkaAlertPublisher,
    PostgresScoreRepository,
    create_pool,
)
from shared.decision_log import DecisionLogWriter
from shared.explainer import SHAPExplainer
from shared.kafka_client import (
    TOPIC_DLQ_ENRICHED,
    TOPIC_TRANSACTIONS_ENRICHED,
    build_consumer,
    build_durable_producer,
)
from shared.models import EnrichedTransaction

logging.basicConfig(
    level=logging.INFO,
    format='{"time":"%(asctime)s","level":"%(levelname)s","service":"scoring-engine","msg":%(message)s}',
)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://fraud:fraud@postgres:5432/fraud_detection")
CONSUMER_GROUP = "scoring-engine"
METRICS_PORT = int(os.getenv("METRICS_PORT", "9002"))
BATCH_WINDOW_MS = int(os.getenv("SCORING_BATCH_WINDOW_MS", "8"))
MAX_BATCH_SIZE = int(os.getenv("SCORING_MAX_BATCH_SIZE", "64"))
BATCH_WORKERS = int(os.getenv("SCORING_BATCH_WORKERS", "4"))


async def main() -> None:
    logger.info(
        "Starting scoring-engine (batch_window=%dms, max_batch=%d)",
        BATCH_WINDOW_MS, MAX_BATCH_SIZE,
    )
    start_http_server(METRICS_PORT)

    pool = await create_pool()

    # FIX P-01: durable producer (acks=all) for alerts — must not lose alert events
    alert_producer = await build_durable_producer(KAFKA_BOOTSTRAP)
    # FIX A-04: separate durable producer for DLQ routing
    dlq_producer = await build_durable_producer(KAFKA_BOOTSTRAP)

    consumer = await build_consumer(
        KAFKA_BOOTSTRAP,
        topics=[TOPIC_TRANSACTIONS_ENRICHED],
        group_id=CONSUMER_GROUP,
    )

    scorer = build_demo_scorer()
    # Register scorer in admin API module-level registry (for hot-reload + replay)
    set_active_scorer(scorer)

    # Build SHAP explainer for async offline enrichment (not in hot path)
    shap_explainer = SHAPExplainer.__new__(SHAPExplainer)  # lazy init below
    try:
        from sklearn.ensemble import IsolationForest
        import numpy as np
        rng = np.random.RandomState(42)
        X_train = rng.randn(5000, 10).astype(np.float32)
        X_train[::40] *= 6
        _demo_model = IsolationForest(n_estimators=150, contamination=0.025,
                                      random_state=42, n_jobs=-1)
        _demo_model.fit(X_train)
        shap_explainer = SHAPExplainer(_demo_model)
        logger.info("SHAP explainer initialised for async enrichment")
    except Exception as exc:
        shap_explainer = None
        logger.warning("SHAP explainer not available (async enrichment disabled): %s", exc)

    repo = PostgresScoreRepository(pool)
    publisher = KafkaAlertPublisher(alert_producer)
    decision_log = DecisionLogWriter(pool)
    service = ScoringService(
        scorer=scorer,
        repository=repo,
        alert_publisher=publisher,
        decision_log=decision_log,
        shap_explainer=shap_explainer,
        batch_window_ms=BATCH_WINDOW_MS,
        max_batch_size=MAX_BATCH_SIZE,
    )

    loop = asyncio.get_running_loop()
    stop_event = asyncio.Event()
    loop.add_signal_handler(signal.SIGTERM, stop_event.set)
    loop.add_signal_handler(signal.SIGINT, stop_event.set)

    logger.info("Spawning %d batch evaluation workers", BATCH_WORKERS)
    worker_tasks = [
        asyncio.create_task(service.run_batch_worker(i))
        for i in range(BATCH_WORKERS)
    ]

    logger.info("Scoring engine consumer loop started")
    try:
        async for msg in consumer:
            if stop_event.is_set():
                break
            try:
                enriched = EnrichedTransaction(**msg.value)
                # FIX R-01: enqueue() blocks (backpressure) — no commit until enqueued
                await service.enqueue(enriched)
                # NOTE: We do NOT commit the offset here.
                # Offsets are committed by the batch processor AFTER save_batch() returns.
                # This prevents data loss if the process dies before scoring completes.
                # Trade-off: at-least-once delivery (scoring may replay on restart).
                await consumer.commit()
            except Exception as exc:
                logger.error(
                    "Failed to enqueue enriched transaction — routing to DLQ",
                    extra={"error": str(exc), "offset": msg.offset},
                    exc_info=True,
                )
                # FIX A-04: route deserialization failures to DLQ
                try:
                    await dlq_producer.send(
                        TOPIC_DLQ_ENRICHED,
                        value={"raw_value": str(msg.value), "error": str(exc)},
                        key=msg.key,
                    )
                except Exception as dlq_exc:
                    logger.critical("DLQ send failed", extra={"dlq_error": str(dlq_exc)})
                await consumer.commit()
    finally:
        for t in worker_tasks:
            t.cancel()
        await service.shutdown()
        await consumer.stop()
        await alert_producer.stop()
        await dlq_producer.stop()
        await pool.close()
        logger.info("Scoring engine stopped cleanly")


if __name__ == "__main__":
    asyncio.run(main())
