"""
Unit tests for the Scoring Engine domain scorer.

Uses the demo IsolationForest model to validate:
- Correct ScoredTransaction output structure
- Risk tier classification logic
- Batch scoring consistency
- High-anomaly injection detection
"""

from __future__ import annotations

import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "..", ".."))

import time
from datetime import datetime
import numpy as np
import pytest

from app.domain.scorer import (
    AnomalyScorer,
    _classify_risk,
    build_demo_scorer,
    ANOMALY_THRESHOLD,
    CRITICAL_THRESHOLD,
    HIGH_THRESHOLD,
    MEDIUM_THRESHOLD,
)
from shared.models import (
    EnrichedTransaction,
    RawTransaction,
    RollingFeatures,
    RiskTier,
    TransactionType,
)


@pytest.fixture(scope="module")
def scorer() -> AnomalyScorer:
    return build_demo_scorer()


def _make_enriched(amount: float = 100.0, tx_count_5m: int = 1) -> EnrichedTransaction:
    raw = RawTransaction(
        user_id="u-001",
        merchant_id="m-001",
        amount=amount,
        currency="USD",
        transaction_type=TransactionType.PURCHASE,
        channel="web",
        merchant_country="US",
        user_country="US",
        timestamp=datetime.utcnow(),
    )
    features = RollingFeatures(
        tx_count_1m=tx_count_5m,
        tx_count_5m=tx_count_5m,
        tx_count_1h=tx_count_5m,
        tx_amount_sum_5m=amount * tx_count_5m,
        tx_amount_avg_1h=amount,
    )
    return EnrichedTransaction(raw=raw, features=features, enrichment_latency_ms=5.0)


class TestRiskClassification:
    def test_below_critical_threshold(self):
        assert _classify_risk(CRITICAL_THRESHOLD - 0.1) == RiskTier.CRITICAL

    def test_below_high_threshold(self):
        assert _classify_risk(HIGH_THRESHOLD - 0.01) == RiskTier.HIGH

    def test_below_medium_threshold(self):
        assert _classify_risk(MEDIUM_THRESHOLD - 0.01) == RiskTier.MEDIUM

    def test_above_medium_threshold(self):
        assert _classify_risk(0.5) == RiskTier.LOW


class TestBatchScoring:
    def test_output_length_matches_input(self, scorer):
        batch = [_make_enriched() for _ in range(10)]
        results = scorer.score_batch(batch, time.perf_counter() * 1000)
        assert len(results) == 10

    def test_all_fields_populated(self, scorer):
        result = scorer.score_batch([_make_enriched()], time.perf_counter() * 1000)[0]
        assert result.transaction_id
        assert result.model_version.startswith("isolation-forest")
        assert result.scoring_latency_ms >= 0
        assert isinstance(result.is_fraud, bool)
        assert result.risk_tier in [t.value for t in RiskTier]

    def test_empty_batch_returns_empty(self, scorer):
        results = scorer.score_batch([], time.perf_counter() * 1000)
        assert results == []

    def test_anomalous_transaction_detected(self, scorer):
        """
        An extremely high-amount transaction with very high tx_count_5m
        should produce a more negative score than a normal transaction.
        """
        normal = _make_enriched(amount=50.0, tx_count_5m=1)
        anomalous = _make_enriched(amount=999_999.0, tx_count_5m=50)

        ts = time.perf_counter() * 1000
        normal_result = scorer.score_batch([normal], ts)[0]
        anomalous_result = scorer.score_batch([anomalous], ts)[0]

        assert anomalous_result.anomaly_score < normal_result.anomaly_score

    def test_batch_size_100(self, scorer):
        """Batches of 100 must complete without error."""
        batch = [_make_enriched(amount=float(i + 1)) for i in range(100)]
        results = scorer.score_batch(batch, time.perf_counter() * 1000)
        assert len(results) == 100
