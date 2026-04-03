"""
Feature Engine — Application Layer

Stateful feature engineering over rolling time windows.

FIXES APPLIED:
  - D-04: kafka_received_at_ms passed through for end-to-end latency tracking
  - Signature updated to pass tx_id to RedisFeatureStore (D-01 fix)
"""

from __future__ import annotations

import logging
import time
from typing import Optional, Protocol

from shared.circuit_breaker import AsyncCircuitBreaker, CircuitBreakerOpenException
from shared.models import EnrichedTransaction, RawTransaction, RollingFeatures
from .graph_service import GraphFeatureService

logger = logging.getLogger(__name__)

HIGH_VALUE_THRESHOLD = float(10_000.0)


class FeatureStore(Protocol):
    """Port: rolling feature state backend (Redis)."""

    async def get_rolling_features(
        self,
        user_id: str,
        tx_id: str,
        amount: float,
        merchant_id: str,
        merchant_country: str,
    ) -> RollingFeatures:
        ...


class EnrichedEventPublisher(Protocol):
    """Port: anything that can publish an EnrichedTransaction."""

    async def publish(self, event: EnrichedTransaction) -> None:
        ...


class FeatureEngineeringService:
    """
    Computes rolling aggregate features for each transaction.

    Design decisions:
    - Redis MULTI/EXEC pipelines are used for atomic time-windowed aggregation.
    - On Redis failure, a degraded default feature vector is used
      and the `feature_degraded` flag is set to True (fail-open policy).
    - kafka_received_at_ms is threaded through to EnrichedTransaction so the
      scoring engine can measure true end-to-end pipeline latency.
    """

    def __init__(
        self,
        feature_store: FeatureStore,
        publisher: EnrichedEventPublisher,
        graph_service: Optional[GraphFeatureService] = None,
    ) -> None:
        self._store = feature_store
        self._publisher = publisher
        self._graph = graph_service
        # Trip after 5 sequential failures, test recovery after 5 seconds
        self._circuit_breaker = AsyncCircuitBreaker(
            name="redis-feature-store",
            failure_threshold=5,
            recovery_timeout_secs=5.0,
        )

    async def process(self, raw: RawTransaction, kafka_received_at_ms: float) -> None:
        """
        Enrich a raw transaction with rolling features and publish the result.

        Args:
            raw: Validated raw transaction received from Kafka.
            kafka_received_at_ms: perf_counter() * 1000 at point of Kafka receive.
                                  Threaded through for end-to-end latency tracking (FIX D-04).
        """
        t0 = time.perf_counter()

        try:
            async with self._circuit_breaker:
                features = await self._store.get_rolling_features(
                    user_id=raw.user_id,
                    tx_id=raw.transaction_id,   # FIX D-01: pass tx_id for composite key
                    amount=raw.amount,
                    merchant_id=raw.merchant_id,
                    merchant_country=raw.merchant_country,
                )
        except CircuitBreakerOpenException:
            # Circuit is OPEN — fast fail immediately without touching Redis
            features = RollingFeatures(feature_degraded=True)
        except Exception as exc:
            # First 5 failures will hit this block before tripping the circuit
            logger.warning(
                "Redis feature store unavailable — using degraded defaults",
                extra={"user_id": raw.user_id, "error": str(exc)},
            )
            features = RollingFeatures(feature_degraded=True)

        features.cross_border = raw.merchant_country != raw.user_country
        features.is_high_value = raw.amount >= HIGH_VALUE_THRESHOLD

        # ── Graph topology enrichment (fail-open: graph unavailability is non-fatal) ──
        if self._graph is not None:
            try:
                graph_features = await self._graph.get_graph_features(
                    user_id=raw.user_id,
                    merchant_id=raw.merchant_id,
                )
                features.graph_shared_flagged_merchant_ratio = graph_features.shared_flagged_merchant_ratio
                features.graph_hops_to_bad_actor = graph_features.hops_to_bad_actor
                features.graph_merchant_degree_centrality = graph_features.merchant_degree_centrality
                features.graph_touched_flagged_merchant = graph_features.touched_flagged_merchant

                # Record the edge for future graph queries
                await self._graph.record_transaction(
                    user_id=raw.user_id,
                    merchant_id=raw.merchant_id,
                    amount=raw.amount,
                    is_fraud=False,  # Updated later if flagged by scoring engine
                )
            except Exception as exc:
                logger.warning(
                    "Graph feature computation failed (non-fatal)",
                    extra={"user_id": raw.user_id, "error": str(exc)},
                )

        elapsed_ms = (time.perf_counter() - t0) * 1000
        enriched = EnrichedTransaction(
            raw=raw,
            features=features,
            enrichment_latency_ms=round(elapsed_ms, 2),
            kafka_received_at_ms=kafka_received_at_ms,   # FIX D-04: thread through
        )

        await self._publisher.publish(enriched)

        logger.info(
            "Transaction enriched",
            extra={
                "transaction_id": raw.transaction_id,
                "user_id": raw.user_id,
                "enrichment_latency_ms": round(elapsed_ms, 2),
                "feature_degraded": features.feature_degraded,
                "tx_count_5m": features.tx_count_5m,
                "cross_border": features.cross_border,
            },
        )
