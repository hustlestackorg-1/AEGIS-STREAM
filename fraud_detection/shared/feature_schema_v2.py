"""
shared/feature_schema_v2.py — Feature Vector Schema v2.0.0

30+ features across 5 categories:
  1. Velocity / time-windowed (8 features)    — from Redis rolling windows
  2. Behavioural baseline (6 features)        — user lifetime profile
  3. Amount anomaly (4 features)              — z-score vs user/merchant/MCC baseline
  4. Temporal & geographic (6 features)       — time-of-day, country risk, cross-border
  5. Graph / network topology (6 features)    — PageRank, cluster, hop distance

DETERMINISM CONTRACT:
  Any reordering of this list MUST be accompanied by a version bump.
  FEATURE_SCHEMA_VERSION = "2.0.0" is stamped on every ScoredTransaction.
  The scorer.py replica of this list MUST stay in sync.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

import numpy as np

# ─── Schema version ───────────────────────────────────────────────────────────
FEATURE_SCHEMA_VERSION = "2.0.0"
N_FEATURES = 30

# ─── FATF high-risk country risk scores (simplified — extend with real list) ──
_FATF_HIGH_RISK = {
    "KP", "IR", "MM", "AF", "YE", "SY", "SS", "LY", "SO",
    "XX", "YY", "ZZ",  # Unknown / chaos test countries
}
_FATF_MEDIUM_RISK = {"NG", "KE", "TZ", "ET", "PK", "BD", "VN"}

def country_risk_score(country: str) -> float:
    """Returns 0.0 (clean) → 1.0 (high risk) based on FATF status."""
    if country in _FATF_HIGH_RISK:
        return 1.0
    if country in _FATF_MEDIUM_RISK:
        return 0.5
    return 0.0


# ─── Feature names (ORDER IS THE CONTRACT) ────────────────────────────────────
FEATURE_NAMES: list[str] = [
    # --- Category 1: Velocity (8) ---
    "tx_count_1m",
    "tx_count_5m",
    "tx_count_1h",
    "tx_amount_sum_5m",
    "tx_amount_sum_1h",
    "tx_amount_avg_1h",
    "tx_amount_stddev_1h",
    "unique_merchants_1h",

    # --- Category 2: Amount anomaly (4) ---
    "amount_raw",
    "amount_z_score_user_30d",       # (amount - user_mean) / user_stddev
    "amount_z_score_merchant_30d",   # (amount - merchant_mean) / merchant_stddev
    "amount_vs_user_max_1h",         # amount / user_max_1h (ratio spike)

    # --- Category 3: Behavioural baseline (6) ---
    "user_lifetime_tx_count",
    "days_since_account_open",
    "unique_countries_7d",
    "user_fraud_rate_90d",           # Historical fraud label rate for this user
    "device_is_new",                 # 1.0 = first time seen, 0.0 = known device
    "session_tx_count",              # Transactions in current session

    # --- Category 4: Temporal & geographic (6) ---
    "hour_sin",                      # sin(2π * hour/24) — periodic encoding
    "hour_cos",                      # cos(2π * hour/24)
    "day_of_week",                   # 0=Mon … 6=Sun
    "is_weekend",
    "cross_border",
    "country_risk_score",            # FATF risk for destination country

    # --- Category 5: Graph / network topology (6) ---
    "beneficiary_pagerank",          # PageRank of receiving account in transfer graph
    "account_cluster_id_encoded",    # Label-encoded cluster (mule ring membership)
    "hop_distance_from_known_fraud", # Graph BFS distance (capped at 5; 5 = no path)
    "in_degree_beneficiary",         # How many senders to this beneficiary?
    "out_degree_sender",             # How many recipients from this sender?
    "shared_device_count",           # Devices shared between this user and flagged users
]

assert len(FEATURE_NAMES) == N_FEATURES, (
    f"FEATURE_NAMES has {len(FEATURE_NAMES)} entries; expected {N_FEATURES}"
)


@dataclass
class FeatureVectorV2:
    """
    Container for a v2.0.0 feature vector.
    Build via FeatureVectorV2.from_enriched_transaction().
    """
    values: np.ndarray   # shape (30,), dtype float32

    @classmethod
    def from_dict(cls, d: dict) -> "FeatureVectorV2":
        """Build from a flat dict of feature values. Missing keys default to 0.0."""
        arr = np.array(
            [float(d.get(name, 0.0)) for name in FEATURE_NAMES],
            dtype=np.float32,
        )
        return cls(values=arr)

    @classmethod
    def from_enriched(cls, tx_amount: float, features: dict, graph: dict) -> "FeatureVectorV2":
        """
        Assemble v2 feature vector from three sources:
          - tx_amount: raw amount from the transaction
          - features: enriched feature dict from feature-engine (velocity + behavioural)
          - graph: graph feature dict from Redis pre-fetch
        """
        import math, time as _time
        from datetime import datetime, timezone

        now = datetime.now(timezone.utc)
        hour = now.hour
        dow  = now.weekday()

        user_mean    = features.get("amount_mean_30d", tx_amount)
        user_std     = max(features.get("amount_stddev_30d", 1.0), 1.0)
        merch_mean   = features.get("merchant_amount_mean_30d", tx_amount)
        merch_std    = max(features.get("merchant_amount_stddev_30d", 1.0), 1.0)
        user_max_1h  = max(features.get("tx_amount_max_1h", tx_amount), tx_amount, 1e-9)

        # Temporal periodic encoding
        hour_sin = math.sin(2 * math.pi * hour / 24)
        hour_cos = math.cos(2 * math.pi * hour / 24)

        country = features.get("location_country", "US")
        is_cross_border = float(
            features.get("user_country", "US") != country
        )

        d = {
            # Velocity
            "tx_count_1m":          features.get("tx_count_1m", 0),
            "tx_count_5m":          features.get("tx_count_5m", 0),
            "tx_count_1h":          features.get("tx_count_1h", 0),
            "tx_amount_sum_5m":     features.get("tx_amount_sum_5m", 0.0),
            "tx_amount_sum_1h":     features.get("tx_amount_sum_1h", 0.0),
            "tx_amount_avg_1h":     features.get("tx_amount_avg_1h", 0.0),
            "tx_amount_stddev_1h":  features.get("tx_amount_stddev_1h", 0.0),
            "unique_merchants_1h":  features.get("unique_merchants_1h", 0),
            # Amount anomaly
            "amount_raw":                   tx_amount,
            "amount_z_score_user_30d":      (tx_amount - user_mean) / user_std,
            "amount_z_score_merchant_30d":  (tx_amount - merch_mean) / merch_std,
            "amount_vs_user_max_1h":        tx_amount / user_max_1h,
            # Behavioural baseline
            "user_lifetime_tx_count":   features.get("user_lifetime_tx_count", 0),
            "days_since_account_open":  features.get("days_since_account_open", 0),
            "unique_countries_7d":      features.get("unique_countries_7d", 0),
            "user_fraud_rate_90d":      features.get("user_fraud_rate_90d", 0.0),
            "device_is_new":            float(features.get("device_is_new", False)),
            "session_tx_count":         features.get("session_tx_count", 1),
            # Temporal & geo
            "hour_sin":         hour_sin,
            "hour_cos":         hour_cos,
            "day_of_week":      float(dow),
            "is_weekend":       float(dow >= 5),
            "cross_border":     is_cross_border,
            "country_risk_score": country_risk_score(country),
            # Graph features (defaults = 0 if graph pre-fetch unavailable)
            "beneficiary_pagerank":          graph.get("beneficiary_pagerank", 0.0),
            "account_cluster_id_encoded":    graph.get("account_cluster_id_encoded", -1.0),
            "hop_distance_from_known_fraud": graph.get("hop_distance_from_known_fraud", 5.0),
            "in_degree_beneficiary":         graph.get("in_degree_beneficiary", 0.0),
            "out_degree_sender":             graph.get("out_degree_sender", 0.0),
            "shared_device_count":           graph.get("shared_device_count", 0.0),
        }
        return cls.from_dict(d)

    def to_list(self) -> list[float]:
        return self.values.tolist()

    def to_dict(self) -> dict:
        return dict(zip(FEATURE_NAMES, self.values.tolist()))
