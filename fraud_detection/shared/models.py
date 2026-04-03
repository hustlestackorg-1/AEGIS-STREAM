"""
Shared domain models for the fraud detection platform.

These Pydantic models define the canonical event schemas flowing through
every Kafka topic boundary. All services import from this shared module
to ensure schema consistency without a full Schema Registry dependency.

FIXES APPLIED:
  - D-02: datetime.utcnow() replaced with timezone-aware datetime.now(UTC)
  - D-03: ip_address field validated against Python ipaddress module
  - D-04: kafka_received_at_ms added to EnrichedTransaction for real latency tracking
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from enum import Enum
from ipaddress import ip_address as _parse_ip
from typing import Optional

from pydantic import BaseModel, Field, validator


def _utcnow() -> datetime:
    """Return a timezone-aware UTC datetime. Replaces deprecated datetime.utcnow()."""
    return datetime.now(timezone.utc)


class TransactionType(str, Enum):
    """Enumeration of supported transaction categories."""

    PURCHASE = "purchase"
    TRANSFER = "transfer"
    WITHDRAWAL = "withdrawal"
    DEPOSIT = "deposit"
    REFUND = "refund"


class RiskTier(str, Enum):
    """Risk classification tier assigned post-scoring."""

    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


# ---------------------------------------------------------------------------
# Raw Transaction (written to `transactions.raw` topic by ingestion service)
# ---------------------------------------------------------------------------

class RawTransaction(BaseModel):
    """
    Canonical representation of an inbound transaction event.

    This is the first schema in the pipeline. The ingestion API validates
    against this model before forwarding to Kafka.
    """

    transaction_id: str = Field(
        default_factory=lambda: str(uuid.uuid4()),
        description="UUID v4 uniquely identifying the transaction.",
    )
    user_id: str = Field(..., description="Opaque user identifier.", max_length=128)
    merchant_id: str = Field(..., description="Opaque merchant identifier.", max_length=128)
    amount: float = Field(..., gt=0, description="Transaction amount in base currency units.")
    currency: str = Field(..., min_length=3, max_length=3, description="ISO 4217 currency code.")
    transaction_type: TransactionType
    channel: str = Field(..., description="Originating channel (e.g., 'web', 'mobile', 'atm').", max_length=32)
    # FIX D-03: ip_address validated via ipaddress module
    ip_address: Optional[str] = Field(None, description="Client IP address (IPv4 or IPv6).", max_length=45)
    device_fingerprint: Optional[str] = Field(None, description="Hashed device fingerprint.", max_length=256)
    merchant_country: str = Field(..., min_length=2, max_length=2, description="ISO 3166-1 alpha-2 country code.")
    user_country: str = Field(..., min_length=2, max_length=2, description="User's registered country.")
    # FIX D-02: timezone-aware UTC timestamp
    timestamp: datetime = Field(
        default_factory=_utcnow,
        description="UTC timestamp of the transaction event (timezone-aware).",
    )

    @validator("amount")
    @classmethod
    def amount_must_be_finite(cls, v: float) -> float:
        import math
        if not math.isfinite(v):
            raise ValueError("amount must be a finite number")
        return round(v, 4)

    @validator("ip_address")
    @classmethod
    def ip_address_must_be_valid(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return v
        try:
            _parse_ip(v)
            return v
        except ValueError:
            raise ValueError(f"Invalid IP address format: {v!r}")

    @validator("user_id", "merchant_id")
    @classmethod
    def id_must_be_alphanumeric(cls, v: str) -> str:
        import re
        if not re.match(r"^[a-zA-Z0-9_\-]+$", v):
            raise ValueError(f"ID contains invalid characters: {v!r}")
        return v

    class Config:
        use_enum_values = True


# ---------------------------------------------------------------------------
# Enriched Transaction (written to `transactions.enriched` topic by feature-engine)
# ---------------------------------------------------------------------------

class RollingFeatures(BaseModel):
    """
    Stateful rolling aggregate features computed over a sliding time window.

    All window calculations are performed by the feature engine using Redis
    sorted sets and executed within a pipelined atomic batch.
    """

    tx_count_1m: int = Field(0, description="Transaction count in the last 1 minute.")
    tx_count_5m: int = Field(0, description="Transaction count in the last 5 minutes.")
    tx_count_1h: int = Field(0, description="Transaction count in the last 1 hour.")
    tx_amount_sum_5m: float = Field(0.0, description="Sum of amounts in the last 5 minutes.")
    tx_amount_sum_1h: float = Field(0.0, description="Sum of amounts in the last 1 hour.")
    tx_amount_avg_1h: float = Field(0.0, description="Average amount over the last 1 hour.")
    tx_amount_stddev_1h: float = Field(0.0, description="Std dev of amounts over the last 1 hour.")
    unique_merchants_1h: int = Field(0, description="Distinct merchant count in 1 hour.")
    unique_countries_1h: int = Field(0, description="Distinct merchant countries in 1 hour.")
    cross_border: bool = Field(False, description="True if transaction is cross-border.")
    is_high_value: bool = Field(False, description="True if amount exceeds the 95th percentile threshold.")
    feature_degraded: bool = Field(
        False,
        description="True if Redis was unavailable and features are defaults. "
                    "Used to discount scoring confidence.",
    )

    # ── Graph topology features (populated by GraphFeatureService) ──────────
    graph_shared_flagged_merchant_ratio: float = Field(
        0.0, description="Fraction of user's merchant neighbours who are flagged bad actors."
    )
    graph_hops_to_bad_actor: int = Field(
        -1, description="BFS hops to nearest confirmed bad actor. -1 = none within 4 hops."
    )
    graph_merchant_degree_centrality: float = Field(
        0.0, description="Normalised in-degree centrality of the merchant node."
    )
    graph_touched_flagged_merchant: bool = Field(
        False, description="True if this merchant is in the flagged set."
    )


class EnrichedTransaction(BaseModel):
    """
    A raw transaction decorated with rolling features.
    Published to `transactions.enriched` for the scoring engine.

    FIX D-04: kafka_received_at_ms added to track real end-to-end latency.
    """

    raw: RawTransaction
    features: RollingFeatures
    enrichment_latency_ms: float = Field(
        ..., description="Wall-clock time taken to compute features, in milliseconds."
    )
    # FIX D-04: tracks when the Kafka message was received by the feature engine
    # so the scoring engine can measure true end-to-end pipeline latency.
    kafka_received_at_ms: float = Field(
        default_factory=lambda: __import__("time").perf_counter() * 1000,
        description="perf_counter() * 1000 at the moment the Kafka message was "
                    "received by the feature engine consumer.",
    )


# ---------------------------------------------------------------------------
# Feature Contribution (SHAP explainability output)
# ---------------------------------------------------------------------------

class FeatureContribution(BaseModel):
    """A single SHAP value contribution to an anomaly score."""
    feature_name: str
    shap_value: float
    direction: str   # "increases_risk" | "decreases_risk"
    feature_value: float


# ---------------------------------------------------------------------------
# Scored Transaction (persisted to Postgres)
# ---------------------------------------------------------------------------

class ScoredTransaction(BaseModel):
    """
    An enriched transaction with anomaly score and risk classification.
    Persisted by the scoring engine.

    Determinism fields (model_hash, feature_schema_version, threshold_version)
    allow any past decision to be replayed exactly by the audit/replay system.
    """

    transaction_id: str
    user_id: str
    merchant_id: str
    amount: float
    currency: str
    transaction_type: str
    timestamp: datetime
    anomaly_score: float = Field(
        ...,
        description="Raw IsolationForest decision_function score. "
                    "More negative = more anomalous.",
    )
    is_fraud: bool = Field(
        ..., description="True if anomaly_score is below the configured threshold."
    )
    risk_tier: RiskTier
    features: RollingFeatures
    scoring_latency_ms: float = Field(
        ..., description="True end-to-end latency: Kafka receive → score complete (ms)."
    )
    scored_at: datetime = Field(default_factory=_utcnow)
    model_version: str = Field(..., description="Human-readable model identifier.")
    # ── Determinism / version stamps (set by scorer, immutable after creation) ─────
    model_hash: str = Field(
        ..., description="SHA-256 of the ONNX binary used for this decision."
    )
    feature_schema_version: str = Field(
        ..., description="Semver of the feature vector schema (pin replay correctness)."
    )
    threshold_version: str = Field(
        ..., description="Semver of ANOMALY/HIGH/CRITICAL threshold constants."
    )
    # ── Async-enriched fields (populated after hot path completes) ─────────────
    explanation: Optional[List[FeatureContribution]] = Field(
        None,
        description="SHAP feature contributions — computed async after commit, high/severe only."
    )

    class Config:
        use_enum_values = True


# ---------------------------------------------------------------------------
# Alert (subset of ScoredTransaction, stored in `fraud_alerts` table and served
# via the alert API)
# ---------------------------------------------------------------------------

class FraudAlert(BaseModel):
    """
    A lightweight fraud alert record derived from a scored transaction.
    Stored in the `fraud_alerts` Postgres table and served via the Alert API.
    """

    alert_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    transaction_id: str
    user_id: str
    amount: float
    currency: str
    risk_tier: RiskTier
    anomaly_score: float
    alerted_at: datetime = Field(default_factory=_utcnow)
    reason: str = Field(..., description="Human-readable rationale for the alert.")
    # SHAP explanation forwarded from scoring engine
    explanation: Optional[List[FeatureContribution]] = Field(
        None, description="Ranked SHAP feature contributions."
    )

    class Config:
        use_enum_values = True
