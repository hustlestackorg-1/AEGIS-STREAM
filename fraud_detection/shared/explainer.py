"""
SLA-Backed SHAP Explainability Engine

Wraps a scikit-learn IsolationForest model with SHAP TreeExplainer to generate
mathematically rigorous feature contribution values within the 150ms SLA.

Design notes:
- TreeExplainer is orders of magnitude faster than KernelExplainer — runs in
  <1ms per sample on a trained IsolationForest with 150 estimators.
- Explainability is ONLY computed for HIGH and SEVERE risk tiers to preserve
  the p99 latency SLA on the majority of LOW/MEDIUM traffic.
- Returns a ranked list of FeatureContribution objects (name, shap_value,
  direction) ready to be stored as JSONB and rendered in the Investigator
  Dashboard as a horizontal bar chart.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any, List, Optional

import numpy as np
import shap
from sklearn.ensemble import IsolationForest

logger = logging.getLogger(__name__)

# Canonical ordered list of feature names matching _build_feature_vector() in scorer.py
FEATURE_NAMES: List[str] = [
    "tx_count_1m",
    "tx_count_5m",
    "tx_count_1h",
    "tx_amount_sum_5m",
    "tx_amount_sum_1h",
    "tx_amount_avg_1h",
    "tx_amount_stddev_1h",
    "unique_merchants_1h",
    "unique_countries_1h",
    "cross_border",
]


@dataclass
class FeatureContribution:
    """A single SHAP feature contribution for an explained transaction."""

    feature_name: str
    shap_value: float       # Positive = pushed score toward anomalous; negative = toward normal
    direction: str          # "increases_risk" or "decreases_risk"
    feature_value: float    # The raw feature value at inference time

    def dict(self) -> dict:
        return {
            "feature_name": self.feature_name,
            "shap_value": round(self.shap_value, 5),
            "direction": self.direction,
            "feature_value": round(self.feature_value, 4),
        }


class SHAPExplainer:
    """
    Wraps a fitted IsolationForest with shap.TreeExplainer.

    Usage:
        explainer = SHAPExplainer(isolation_forest)
        contributions = explainer.explain_row(feature_vector_1d)
    """

    def __init__(self, model: IsolationForest) -> None:
        # TreeExplainer construction is the expensive part — happens at startup only
        logger.info("Building SHAP TreeExplainer (one-time startup cost)...")
        self._explainer = shap.TreeExplainer(model)
        logger.info("SHAP TreeExplainer ready.")

    def explain_row(self, X_row: np.ndarray) -> List[FeatureContribution]:
        """
        Compute SHAP values for a single 1-D feature vector.

        Returns feature contributions sorted by absolute impact (highest first).
        """
        if X_row.ndim == 1:
            X_row = X_row.reshape(1, -1)

        try:
            # shap_values returns ndarray of shape (1, n_features)
            shap_values = self._explainer.shap_values(X_row)[0]
        except Exception as exc:
            logger.error("SHAP computation failed: %s", exc)
            return []

        contributions: List[FeatureContribution] = []
        for idx, (name, sv) in enumerate(zip(FEATURE_NAMES, shap_values)):
            contributions.append(
                FeatureContribution(
                    feature_name=name,
                    shap_value=float(sv),
                    direction="increases_risk" if sv > 0 else "decreases_risk",
                    feature_value=float(X_row[0, idx]),
                )
            )

        # Sort by absolute impact, descending
        contributions.sort(key=lambda c: abs(c.shap_value), reverse=True)
        return contributions

    def explain_batch(
        self, X: np.ndarray, risk_tiers: List[Any]
    ) -> List[Optional[List[FeatureContribution]]]:
        """
        Batch SHAP explanation. Only runs SHAP for 'high', 'severe', and 'critical'
        tier rows to preserve p99 latency SLA. Returns None for lower-risk rows.
        Accepts both RiskTier enum instances and plain strings.
        """
        results: List[Optional[List[FeatureContribution]]] = []
        for i, tier in enumerate(risk_tiers):
            # Normalise: RiskTier enum has a .value attribute; strings work directly
            tier_str = tier.value if hasattr(tier, "value") else str(tier)
            if tier_str in ("high", "severe", "critical"):
                results.append(self.explain_row(X[i]))
            else:
                results.append(None)
        return results
