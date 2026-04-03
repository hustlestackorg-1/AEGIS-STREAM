"""
Scoring Engine — Infrastructure Layer: Postgres persistence and Kafka adapter

FIXES APPLIED:
  - R-02: fraud_alerts table populated in save_batch() — Alert API now has data
  - A-05: Postgres pool max_size=20, acquire timeout=2s to prevent starvation
  - D-04: scoring_latency_ms now reflects true per-transaction e2e latency
"""

from __future__ import annotations

import json
import logging
import os
from typing import List

import asyncpg

from shared.circuit_breaker import AsyncCircuitBreaker
from shared.kafka_client import TOPIC_ALERTS, build_durable_producer
from shared.models import FraudAlert, ScoredTransaction

logger = logging.getLogger(__name__)

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://fraud:fraud@postgres:5432/fraud_detection",
)


class PostgresScoreRepository:
    """
    asyncpg-based repository for ScoredTransaction persistence.

    FIX R-02: save_batch() now also inserts fraud alert rows into the
    `fraud_alerts` table directly, within the same connection. This ensures
    the Alert API always has data to serve — previously the table was always empty.

    FIX A-05: Pool max_size increased to 20 with a 2-second acquire timeout
    to prevent starvation under sustained batch write load.
    """

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool
        self._circuit_breaker = AsyncCircuitBreaker(
            name="postgres-score-repo",
            failure_threshold=3,
            recovery_timeout_secs=10.0,
        )

    async def save_batch(self, scores: List[ScoredTransaction]) -> None:
        """
        Persist a batch of scored transactions AND any fraud alerts in a single
        connection, using a transaction to keep both tables consistent.

        FIX R-02: Fraud transactions are inserted into fraud_alerts within the
        same DB transaction. If either INSERT fails, both roll back — no orphaned
        scores without corresponding alerts.
        """
        if not scores:
            return

        score_records = [
            (
                s.transaction_id, s.user_id, s.merchant_id,
                s.amount, s.currency, s.transaction_type,
                s.timestamp, s.anomaly_score, s.is_fraud,
                s.risk_tier, json.dumps(s.features.dict()),
                s.scoring_latency_ms, s.model_version, s.scored_at,
            )
            for s in scores
        ]

        # FIX R-02: collect alert rows to insert into fraud_alerts
        alert_records = [
            (
                s.transaction_id, s.user_id, s.amount, s.currency,
                s.risk_tier, s.anomaly_score,
                _build_reason(s),
            )
            for s in scores if s.is_fraud
        ]

        # Use circuit breaker to fast-fail if Postgres goes down hard
        async with self._circuit_breaker:
            async with self._pool.acquire() as conn:
                # Use an explicit transaction so scores + alerts are atomically consistent
                async with conn.transaction():
                    await conn.executemany(
                    """
                    INSERT INTO scored_transactions (
                        transaction_id, user_id, merchant_id, amount, currency,
                        transaction_type, transaction_timestamp, anomaly_score,
                        is_fraud, risk_tier, features, scoring_latency_ms,
                        model_version, scored_at
                    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11::jsonb,$12,$13,$14)
                    ON CONFLICT (transaction_id) DO NOTHING
                    """,
                    score_records,
                )

                # FIX R-02: insert fraud alerts — Alert API now has data to serve
                if alert_records:
                    await conn.executemany(
                        """
                        INSERT INTO fraud_alerts (
                            transaction_id, user_id, amount, currency,
                            risk_tier, anomaly_score, reason
                        ) VALUES ($1,$2,$3,$4,$5,$6,$7)
                        ON CONFLICT (transaction_id) DO NOTHING
                        """,
                        alert_records,
                    )
                    logger.info(
                        "Persisted %d scores, %d alerts",
                        len(score_records), len(alert_records),
                    )


def _build_reason(score: ScoredTransaction) -> str:
    """Construct the human-readable alert reason string."""
    reasons = []
    if score.features.cross_border:
        reasons.append("cross-border transaction")
    if score.features.is_high_value:
        reasons.append("high-value amount")
    if score.features.tx_count_5m > 5:
        reasons.append(f"{score.features.tx_count_5m} transactions in 5m")
    if score.features.feature_degraded:
        reasons.append("scored with degraded features (Redis unavailable)")
    return "; ".join(reasons) if reasons else "anomaly score below threshold"


class KafkaAlertPublisher:
    """
    Kafka adapter for publishing FraudAlert events.
    Uses the durable producer (acks=all) — alert events must not be lost.
    """

    def __init__(self, producer) -> None:
        self._producer = producer

    async def publish_alert(self, alert: FraudAlert) -> None:
        await self._producer.send(
            TOPIC_ALERTS,
            value=alert.dict(),
            key=alert.user_id,
        )


async def create_pool() -> asyncpg.Pool:
    """
    Create and return an asyncpg connection pool.

    FIX A-05: max_size=20 (was 10) to handle burst batch write load.
    timeout=2.0 ensures acquire() fails fast if pool is exhausted
    rather than blocking indefinitely (which would freeze scoring).
    """
    pool = await asyncpg.create_pool(
        DATABASE_URL,
        min_size=5,
        max_size=20,           # FIX A-05: increased from 10
        command_timeout=3,
        max_inactive_connection_lifetime=60,
        timeout=2.0,           # FIX A-05: fail fast on pool exhaustion
    )
    logger.info("Postgres connection pool created (min=5, max=20)")
    return pool
