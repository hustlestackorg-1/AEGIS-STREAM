"""
Scoring Engine — Application Layer (Deterministic Edition)

CHANGES:
  - _process_batch() now captures raw_payloads + feature_vectors BEFORE scoring.
  - DecisionLogWriter.append_batch() called BEFORE Kafka offset commit (audit-first).
  - Async SHAP enrichment fires after commit — zero latency impact on hot path.
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import List, Optional, Protocol

import numpy as np
from prometheus_client import Counter, Gauge, Histogram

from app.domain.scorer import AnomalyScorer, _build_feature_vector
from shared.decision_log import DecisionLogWriter
from shared.explainer import SHAPExplainer
from shared.models import EnrichedTransaction, FraudAlert, RiskTier, ScoredTransaction

logger = logging.getLogger(__name__)

# ── Prometheus metrics ───────────────────────────────────────────────────────
SCORED_COUNTER = Counter(
    "scoring_transactions_total",
    "Total transactions processed by the scoring engine",
    ["is_fraud", "risk_tier"],
)
SCORE_LATENCY = Histogram(
    "scoring_inference_duration_seconds",
    "Latency of IsolationForest batch inference",
    buckets=[0.001, 0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.15, 0.25, 0.5],
)
E2E_LATENCY = Histogram(
    "scoring_e2e_duration_ms",
    "True end-to-end latency: Kafka receive → score persisted (ms)",
    buckets=[5, 10, 25, 50, 75, 100, 125, 150, 200, 300, 500],
)
BATCH_SIZE_GAUGE = Gauge("scoring_batch_size", "Transactions in last batch")
FRAUD_ALERT_COUNTER = Counter("scoring_fraud_alerts_total", "Fraud alerts generated", ["risk_tier"])
QUEUE_DEPTH_GAUGE = Gauge("scoring_batch_queue_depth", "Transactions in batch buffer")
DL_APPEND_ERRORS = Counter("scoring_decision_log_errors_total", "Decision log append failures")


class ScoreRepository(Protocol):
    async def save_batch(self, scores: List[ScoredTransaction]) -> None: ...


class AlertPublisher(Protocol):
    async def publish_alert(self, alert: FraudAlert) -> None: ...


class ScoringService:
    """
    Application service orchestrating deterministic, auditable fraud scoring.

    Scoring pipeline per batch:
      1. Capture raw_payloads + feature_vectors (for replay system)
      2. ONNX inference → ScoredTransaction list (deterministic hot path)
      3. Append to decision_log BEFORE Kafka commit (audit-first)
      4. Persist to scored_transactions + fraud_alerts
      5. Publish Kafka alert events
      6. Fire async SHAP enrichment (background, non-blocking)
    """

    def __init__(
        self,
        scorer: AnomalyScorer,
        repository: ScoreRepository,
        alert_publisher: AlertPublisher,
        decision_log: Optional[DecisionLogWriter] = None,
        shap_explainer: Optional[SHAPExplainer] = None,
        *,
        batch_window_ms: int = 8,
        max_batch_size: int = 64,
    ) -> None:
        self._scorer = scorer
        self._repo = repository
        self._publisher = alert_publisher
        self._decision_log = decision_log
        self._shap_explainer = shap_explainer
        self._batch_window_ms = batch_window_ms
        self._max_batch_size = max_batch_size
        self._queue: asyncio.Queue[EnrichedTransaction] = asyncio.Queue(maxsize=2048)
        self._running = False

    async def enqueue(self, transaction: EnrichedTransaction) -> None:
        """Blocking put — applies backpressure on the Kafka consumer when full."""
        QUEUE_DEPTH_GAUGE.set(self._queue.qsize())
        await self._queue.put(transaction)

    async def run_batch_worker(self, worker_id: int) -> None:
        """Efficient batch accumulation using asyncio.wait_for()."""
        self._running = True
        window_secs = self._batch_window_ms / 1000.0
        logger.info(
            "Batch worker %d started (window=%dms, max_batch=%d)",
            worker_id, self._batch_window_ms, self._max_batch_size,
        )

        while self._running:
            batch: List[EnrichedTransaction] = []
            try:
                first = await asyncio.wait_for(self._queue.get(), timeout=window_secs)
                batch.append(first)
            except asyncio.TimeoutError:
                continue

            deadline = time.perf_counter() + window_secs
            while len(batch) < self._max_batch_size and time.perf_counter() < deadline:
                try:
                    batch.append(self._queue.get_nowait())
                except asyncio.QueueEmpty:
                    break

            await self._process_batch(batch)

    async def _process_batch(self, batch: List[EnrichedTransaction]) -> None:
        """
        Core batch pipeline — deterministic hot path + audit-first logging.
        """
        BATCH_SIZE_GAUGE.set(len(batch))
        inference_start_ms = time.perf_counter() * 1000

        # ── Step 1: Capture inputs for replay system BEFORE scoring ────────────
        raw_payloads: dict[str, dict] = {
            tx.raw.transaction_id: tx.raw.model_dump() for tx in batch
        }
        feature_vectors: dict[str, list] = {
            tx.raw.transaction_id: _build_feature_vector(tx).tolist() for tx in batch
        }

        # ── Step 2: Deterministic ONNX hot path ────────────────────────────────
        with SCORE_LATENCY.time():
            try:
                scored = self._scorer.score_batch(batch, inference_start_ms)
            except Exception as exc:
                logger.error(
                    "Batch scoring failed — dropping batch",
                    extra={"batch_size": len(batch), "error": str(exc)},
                    exc_info=True,
                )
                return

        # ── Step 3: Append to decision_log BEFORE offset commit ────────────────
        if self._decision_log is not None:
            try:
                await self._decision_log.append_batch(scored, raw_payloads, feature_vectors)
            except Exception as exc:
                DL_APPEND_ERRORS.inc()
                logger.error("Decision log append error: %s", exc, exc_info=True)
                # Non-fatal — continue pipeline; audit gap logged to Prometheus

        # ── Step 4: Persist scores + alerts ────────────────────────────────────
        now_ms = time.perf_counter() * 1000
        for tx, score in zip(batch, scored):
            E2E_LATENCY.observe(now_ms - tx.kafka_received_at_ms)

        try:
            await self._repo.save_batch(scored)
        except Exception as exc:
            logger.error(
                "Score persistence failed",
                extra={"batch_size": len(scored), "error": str(exc)},
                exc_info=True,
            )

        # ── Step 5: Publish alerts + metrics ───────────────────────────────────
        for score in scored:
            SCORED_COUNTER.labels(is_fraud=str(score.is_fraud), risk_tier=score.risk_tier).inc()
            if score.is_fraud:
                alert = _build_alert(score)
                await self._publisher.publish_alert(alert)
                FRAUD_ALERT_COUNTER.labels(risk_tier=score.risk_tier).inc()
                logger.warning(
                    "Fraud alert generated",
                    extra={
                        "transaction_id": score.transaction_id,
                        "risk_tier": score.risk_tier,
                        "anomaly_score": score.anomaly_score,
                        "model_hash": score.model_hash[:16],
                    },
                )

        # ── Step 6: Async SHAP enrichment (non-blocking background task) ───────
        if self._shap_explainer is not None:
            high_risk = [s for s in scored if s.risk_tier in ("high", "severe", "critical")]
            if high_risk:
                asyncio.create_task(
                    self._enrich_explanations_async(high_risk, feature_vectors)
                )

    async def _enrich_explanations_async(
        self,
        scored: List[ScoredTransaction],
        feature_vectors: dict[str, list],
    ) -> None:
        """
        Compute SHAP values for high-risk transactions AFTER the hot path
        has returned. Updates the scored_transactions row via the repo.
        No latency impact on the scoring pipeline.
        """
        if self._shap_explainer is None:
            return
        try:
            for score in scored:
                fv = feature_vectors.get(score.transaction_id)
                if fv is None:
                    continue
                X_row = np.array(fv, dtype=np.float32)
                explanation = self._shap_explainer.explain_row(X_row)
                if explanation:
                    from dataclasses import asdict
                    from shared.models import FeatureContribution
                    score.explanation = [FeatureContribution(**asdict(c)) for c in explanation]

            # Persist updated explanations
            await self._repo.save_batch(scored)
        except Exception as exc:
            logger.warning("Async SHAP enrichment failed (non-fatal): %s", exc)

    async def shutdown(self) -> None:
        """Gracefully drain the queue before shutdown."""
        self._running = False
        remaining = []
        while not self._queue.empty():
            try:
                remaining.append(self._queue.get_nowait())
            except asyncio.QueueEmpty:
                break
        if remaining:
            logger.info("Flushing %d remaining transactions on shutdown", len(remaining))
            await self._process_batch(remaining)


def _build_alert(score: ScoredTransaction) -> FraudAlert:
    """Construct a FraudAlert from a ScoredTransaction."""
    reasons = []
    if score.features.cross_border:
        reasons.append("cross-border transaction")
    if score.features.is_high_value:
        reasons.append("high-value amount")
    if score.features.tx_count_5m > 5:
        reasons.append(f"{score.features.tx_count_5m} transactions in 5m")
    if score.features.feature_degraded:
        reasons.append("scored with degraded features (Redis unavailable)")
    if not reasons:
        reasons.append("anomaly score below threshold")
    return FraudAlert(
        transaction_id=score.transaction_id,
        user_id=score.user_id,
        amount=score.amount,
        currency=score.currency,
        risk_tier=score.risk_tier,
        anomaly_score=score.anomaly_score,
        reason="; ".join(reasons),
    )
