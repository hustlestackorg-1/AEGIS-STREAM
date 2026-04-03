"""
Unit tests for the Feature Engineering Application Service.

These tests are fully self-contained — no external Redis or Kafka required.
The feature store and publisher ports are mocked in-process.
"""

from __future__ import annotations

import asyncio
import pytest
from unittest.mock import AsyncMock, MagicMock
from datetime import datetime

import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "..", ".."))

from app.application.feature_service import FeatureEngineeringService
from shared.models import EnrichedTransaction, RawTransaction, RollingFeatures, TransactionType


def _make_raw_tx(**overrides) -> RawTransaction:
    defaults = dict(
        user_id="user-001",
        merchant_id="merch-42",
        amount=120.50,
        currency="USD",
        transaction_type=TransactionType.PURCHASE,
        channel="web",
        merchant_country="US",
        user_country="US",
        timestamp=datetime.utcnow(),
    )
    defaults.update(overrides)
    return RawTransaction(**defaults)


def _make_features(**overrides) -> RollingFeatures:
    base = RollingFeatures(tx_count_1m=2, tx_count_5m=3, tx_count_1h=5)
    for k, v in overrides.items():
        object.__setattr__(base, k, v)
    return base


class TestFeatureEngineeringService:

    @pytest.mark.asyncio
    async def test_enrich_publishes_event(self):
        """Service must publish an EnrichedTransaction after processing."""
        mock_store = AsyncMock()
        mock_store.get_rolling_features.return_value = _make_features()
        mock_publisher = AsyncMock()

        svc = FeatureEngineeringService(feature_store=mock_store, publisher=mock_publisher)
        raw = _make_raw_tx()

        await svc.process(raw)

        mock_publisher.publish.assert_awaited_once()
        call_arg: EnrichedTransaction = mock_publisher.publish.call_args[0][0]
        assert call_arg.raw.transaction_id == raw.transaction_id

    @pytest.mark.asyncio
    async def test_cross_border_detection(self):
        """cross_border flag must be True when merchant and user countries differ."""
        mock_store = AsyncMock()
        mock_store.get_rolling_features.return_value = _make_features()
        mock_publisher = AsyncMock()

        svc = FeatureEngineeringService(feature_store=mock_store, publisher=mock_publisher)
        raw = _make_raw_tx(merchant_country="GB", user_country="US")

        await svc.process(raw)
        call_arg: EnrichedTransaction = mock_publisher.publish.call_args[0][0]
        assert call_arg.features.cross_border is True

    @pytest.mark.asyncio
    async def test_same_country_not_cross_border(self):
        """cross_border must be False when merchant and user countries are the same."""
        mock_store = AsyncMock()
        mock_store.get_rolling_features.return_value = _make_features()
        mock_publisher = AsyncMock()

        svc = FeatureEngineeringService(feature_store=mock_store, publisher=mock_publisher)
        raw = _make_raw_tx(merchant_country="US", user_country="US")

        await svc.process(raw)
        call_arg: EnrichedTransaction = mock_publisher.publish.call_args[0][0]
        assert call_arg.features.cross_border is False

    @pytest.mark.asyncio
    async def test_high_value_flag(self):
        """is_high_value must be True for amounts >= HIGH_VALUE_THRESHOLD (10,000)."""
        mock_store = AsyncMock()
        mock_store.get_rolling_features.return_value = _make_features()
        mock_publisher = AsyncMock()

        svc = FeatureEngineeringService(feature_store=mock_store, publisher=mock_publisher)
        raw = _make_raw_tx(amount=15_000.0)

        await svc.process(raw)
        call_arg: EnrichedTransaction = mock_publisher.publish.call_args[0][0]
        assert call_arg.features.is_high_value is True

    @pytest.mark.asyncio
    async def test_redis_failure_produces_degraded_features(self):
        """On Redis failure, service must fail open with feature_degraded=True."""
        mock_store = AsyncMock()
        mock_store.get_rolling_features.side_effect = ConnectionError("Redis down")
        mock_publisher = AsyncMock()

        svc = FeatureEngineeringService(feature_store=mock_store, publisher=mock_publisher)
        raw = _make_raw_tx()

        # Should NOT raise — must fail open
        await svc.process(raw)

        call_arg: EnrichedTransaction = mock_publisher.publish.call_args[0][0]
        assert call_arg.features.feature_degraded is True

    @pytest.mark.asyncio
    async def test_enrichment_latency_recorded(self):
        """enrichment_latency_ms must be a positive float."""
        mock_store = AsyncMock()
        mock_store.get_rolling_features.return_value = _make_features()
        mock_publisher = AsyncMock()

        svc = FeatureEngineeringService(feature_store=mock_store, publisher=mock_publisher)
        await svc.process(_make_raw_tx())

        call_arg: EnrichedTransaction = mock_publisher.publish.call_args[0][0]
        assert call_arg.enrichment_latency_ms > 0
