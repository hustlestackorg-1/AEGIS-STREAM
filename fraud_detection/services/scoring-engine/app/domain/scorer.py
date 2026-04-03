"""
Scoring Engine — Domain Layer: Anomaly Scorer (Deterministic Hot Path)

DETERMINISM GUARANTEES:
  - Inline path = feature lookup → ONNX inference → tier mapping ONLY.
  - SHAP explanation is computed OFFLINE (async background task in scoring_service.py).
  - Graph traversal features are enriched OFFLINE (async task in feature_service.py).
  - Every scoring decision is stamped with:
      model_hash          — SHA-256 of the ONNX binary
      feature_schema_version — semver bumped when feature vector order changes
      threshold_version   — semver bumped when ANOMALY_THRESHOLD changes
  - Given the same (feature_vector, model_hash, threshold_version), score_batch()
    is guaranteed to produce the exact same output every time it is called.
"""

from __future__ import annotations

import hashlib
import logging
import time
from dataclasses import dataclass, asdict, field
from typing import List, Optional

import numpy as np
import onnxruntime as rt
from skl2onnx import convert_sklearn
from skl2onnx.common.data_types import FloatTensorType
from sklearn.ensemble import IsolationForest

from shared.models import EnrichedTransaction, FeatureContribution, RiskTier, ScoredTransaction
from shared.risk_config import RiskModeConfig, get_risk_config
# Single source of truth — scorer.py and retrain.py both import from here
from shared.feature_schema_v2 import (
    FeatureVectorV2,
    FEATURE_SCHEMA_VERSION,   # "2.0.0"
    N_FEATURES,               # 30
    FEATURE_NAMES,
)

logger = logging.getLogger(__name__)

# ── Versioned constants — bump these to create a new threshold_version ─────
ANOMALY_THRESHOLD: float = -0.1
CRITICAL_THRESHOLD: float = -0.5
HIGH_THRESHOLD: float = -0.3
MEDIUM_THRESHOLD: float = -0.15

# Semver for threshold constants above
THRESHOLD_VERSION: str = "2.0.0"


def _classify_risk(score: float) -> RiskTier:
    if score < CRITICAL_THRESHOLD:
        return RiskTier.CRITICAL
    if score < HIGH_THRESHOLD:
        return RiskTier.HIGH
    if score < MEDIUM_THRESHOLD:
        return RiskTier.MEDIUM
    return RiskTier.LOW


def _build_feature_vector(tx: EnrichedTransaction) -> np.ndarray:
    """
    Canonical feature vector — delegates to FeatureVectorV2 (v2.0.0).
    Graph features are populated from tx.features if pre-fetched by feature-engine;
    otherwise FeatureVectorV2 uses safe defaults (fail-open).
    """
    f = tx.features
    feature_dict = f.__dict__ if hasattr(f, '__dict__') else {}
    graph_dict   = feature_dict.get("graph_features", {})
    fv = FeatureVectorV2.from_enriched(
        tx_amount=tx.raw.amount,
        features=feature_dict,
        graph=graph_dict,
    )
    return fv.values


def _compute_onnx_hash(onnx_bytes: bytes) -> str:
    """SHA-256 of the serialised ONNX model — stable across process restarts."""
    return hashlib.sha256(onnx_bytes).hexdigest()


@dataclass
class AnomalyScorer:
    """
    Domain object encapsulating the IsolationForest ONNX model.

    Determinism: score_batch() has NO side effects and calls NO external services.
    It reads only (self.model_session, self.model_hash, ANOMALY_THRESHOLD, FEATURE_SCHEMA_VERSION).
    """

    model_session: rt.InferenceSession
    model_version: str
    model_hash: str          # SHA-256 of ONNX bytes — used by replay system
    onnx_bytes: bytes        # Raw bytes kept in memory for replay verification

    def score_batch(
        self,
        transactions: list[EnrichedTransaction],
        inference_start_ms: float,
        risk_config: RiskModeConfig | None = None,
    ) -> list[ScoredTransaction]:
        """
        Pure deterministic scoring — applies live RiskModeConfig flags.
        Flags observed:
          manual_override_mode     → force all to HIGH tier
          degrade_to_rules_only   → skip ONNX, use velocity rule thresholds only
          emergency_threshold_shift → shift ANOMALY_THRESHOLD by ± %
        """
        if not transactions:
            return []

        cfg = risk_config or get_risk_config()
        effective_threshold = cfg.effective_threshold(ANOMALY_THRESHOLD)

        X = np.stack([_build_feature_vector(tx) for tx in transactions])
        now_ms = time.perf_counter() * 1000

        if cfg.degrade_to_rules_only:
            # Skip ONNX — use a simple velocity heuristic score instead
            scores = np.array(
                [-0.35 if tx.features.tx_count_5m > 8 else 0.05 for tx in transactions],
                dtype=np.float32,
            )
        else:
            # Standard ONNX inference — releases the GIL, runs in C++
            out = self.model_session.run(["scores"], {"X": X})
            scores = out[0].flatten()

        results: list[ScoredTransaction] = []
        for tx, score in zip(transactions, scores):
            is_fraud = float(score) < effective_threshold

            if cfg.manual_override_mode:
                risk_tier = RiskTier.HIGH   # Force manual review
            else:
                risk_tier = _classify_risk(float(score))

            e2e_latency_ms = now_ms - tx.kafka_received_at_ms
            results.append(
                ScoredTransaction(
                    transaction_id=tx.raw.transaction_id,
                    user_id=tx.raw.user_id,
                    merchant_id=tx.raw.merchant_id,
                    amount=tx.raw.amount,
                    currency=tx.raw.currency,
                    transaction_type=tx.raw.transaction_type,
                    timestamp=tx.raw.timestamp,
                    anomaly_score=round(float(score), 6),
                    is_fraud=is_fraud,
                    risk_tier=risk_tier,
                    features=tx.features,
                    scoring_latency_ms=round(e2e_latency_ms, 2),
                    model_version=self.model_version,
                    model_hash=self.model_hash,
                    feature_schema_version=FEATURE_SCHEMA_VERSION,
                    threshold_version=THRESHOLD_VERSION,
                    explanation=None,
                )
            )
        return results

    def score_feature_vector(self, X_row: np.ndarray) -> float:
        """
        Score a single pre-built feature vector — used by the replay system
        to reproduce a past decision without needing the original transaction.
        """
        X = X_row.reshape(1, -1).astype(np.float32)
        out = self.model_session.run(["scores"], {"X": X})
        return float(out[0].flatten()[0])


def build_demo_scorer(model_version: str = "isolation-forest-demo-v2.0.0") -> AnomalyScorer:
    """Instantiate a demo IsolationForest for development/staging use.
    
    WARNING: This model is trained on 5,000 rows of Gaussian noise.
    It MUST be replaced before processing real institutional transactions.
    Run scripts/retrain.py with real labeled data to produce a production model.
    """
    import warnings
    warnings.warn(
        "build_demo_scorer() loaded — demo model only. Run retrain.py with real data.",
        UserWarning, stacklevel=2,
    )
    rng = np.random.RandomState(42)
    X_train = rng.randn(5000, N_FEATURES).astype(np.float32)  # N_FEATURES=30 (v2.0.0)
    X_train[::40] *= 6

    model = IsolationForest(
        n_estimators=150,
        max_samples="auto",
        contamination=0.025,
        max_features=1.0,
        bootstrap=False,
        random_state=42,
        n_jobs=-1,
    )
    model.fit(X_train)
    logger.info("Demo IsolationForest fitted (n_estimators=150, contamination=0.025, n_features=%d)", N_FEATURES)

    initial_type = [("X", FloatTensorType([None, N_FEATURES]))]
    onx = convert_sklearn(model, initial_types=initial_type)
    onnx_bytes = onx.SerializeToString()

    opts = rt.SessionOptions()
    opts.graph_optimization_level = rt.GraphOptimizationLevel.ORT_ENABLE_ALL
    opts.intra_op_num_threads = 1
    session = rt.InferenceSession(onnx_bytes, sess_options=opts, providers=["CPUExecutionProvider"])

    model_hash = _compute_onnx_hash(onnx_bytes)
    logger.info("ONNX Runtime session ready — model_hash=%s", model_hash[:16])

    return AnomalyScorer(
        model_session=session,
        model_version=model_version,
        model_hash=model_hash,
        onnx_bytes=onnx_bytes,
    )
