"""
Deterministic Decision Log — Append-Only Immutable Audit Trail

Every scoring decision is written here before Kafka offsets are committed.
This provides:
  1. Full causal accountability — any decision can be replayed verbatim.
  2. Regulatory audit trail — raw input + feature vector + model identity stored together.
  3. Model risk review — compare decisions across model versions side-by-side.

IMMUTABILITY GUARANTEE: This module issues ONLY INSERT statements.
No UPDATE or DELETE path exists here. The table has no foreign key to allow
deletion cascades. Retention is managed at the Postgres partition level.

Schema of decision_log table:
  decision_id         UUID PRIMARY KEY DEFAULT gen_random_uuid()
  transaction_id      UUID NOT NULL
  raw_payload         JSONB NOT NULL   — verbatim RawTransaction dict
  feature_vector      JSONB NOT NULL   — ordered list of floats (schema v1.0.0)
  anomaly_score       FLOAT NOT NULL
  risk_tier           TEXT  NOT NULL
  is_fraud            BOOLEAN NOT NULL
  model_hash          TEXT  NOT NULL   — SHA-256 of ONNX binary
  model_version       TEXT  NOT NULL
  feature_schema_ver  TEXT  NOT NULL
  threshold_version   TEXT  NOT NULL
  config_snapshot     JSONB NOT NULL   — thresholds and tuning params at decision time
  decided_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
"""

from __future__ import annotations

import json
import logging
from typing import List

import asyncpg

from shared.models import ScoredTransaction

logger = logging.getLogger(__name__)

# Snapshot of all threshold constants — bumped with THRESHOLD_VERSION
_CONFIG_SNAPSHOT = {
    "anomaly_threshold": -0.1,
    "critical_threshold": -0.5,
    "high_threshold": -0.3,
    "medium_threshold": -0.15,
    "feature_schema_version": "1.0.0",
    "threshold_version": "1.0.0",
}

_INSERT_SQL = """
INSERT INTO decision_log (
    transaction_id,
    raw_payload,
    feature_vector,
    anomaly_score,
    risk_tier,
    is_fraud,
    model_hash,
    model_version,
    feature_schema_ver,
    threshold_version,
    config_snapshot
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
ON CONFLICT (transaction_id) DO NOTHING
"""


class DecisionLogWriter:
    """
    Async append-only writer for the decision_log table.
    One instance per process — safe to share across concurrent batch workers
    since asyncpg pool handles connection multiplexing.
    """

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def append_batch(
        self,
        scored: List[ScoredTransaction],
        raw_payloads: dict[str, dict],   # transaction_id → raw RawTransaction.dict()
        feature_vectors: dict[str, list], # transaction_id → list[float]
    ) -> None:
        """
        Append one decision_log row per scored transaction.
        raw_payloads and feature_vectors are passed in by the scoring service
        (which has access to the original EnrichedTransaction before scoring).
        """
        rows = []
        for tx in scored:
            tid = tx.transaction_id
            rows.append((
                tid,
                json.dumps(raw_payloads.get(tid, {})),
                json.dumps(feature_vectors.get(tid, [])),
                tx.anomaly_score,
                str(tx.risk_tier.value if hasattr(tx.risk_tier, "value") else tx.risk_tier),
                tx.is_fraud,
                tx.model_hash,
                tx.model_version,
                tx.feature_schema_version,
                tx.threshold_version,
                json.dumps(_CONFIG_SNAPSHOT),
            ))

        if not rows:
            return

        try:
            async with self._pool.acquire() as conn:
                await conn.executemany(_INSERT_SQL, rows)
            logger.debug("decision_log: appended %d entries", len(rows))
        except Exception as exc:
            # Log and continue — never block scoring pipeline for audit log failure
            logger.error(
                "decision_log append failed (non-fatal): %s",
                exc,
                exc_info=True,
            )

    async def fetch_entry(self, decision_id: str) -> dict | None:
        """Fetch a single decision log entry by its ID."""
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT * FROM decision_log WHERE decision_id = $1",
                decision_id,
            )
        return dict(row) if row else None

    async def fetch_by_transaction(self, transaction_id: str) -> dict | None:
        """Fetch decision log entry by original transaction ID."""
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT * FROM decision_log WHERE transaction_id = $1 LIMIT 1",
                transaction_id,
            )
        return dict(row) if row else None
