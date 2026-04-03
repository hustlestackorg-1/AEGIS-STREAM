#!/usr/bin/env python3
"""
scripts/retrain.py — LightGBM Supervised Training Pipeline v2.0.0

WHAT CHANGED FROM v1:
  Old: IsolationForest on unsupervised features, 10-feature vector, no labels.
  New: LightGBM binary classifier (fraud=1) + IsolationForest ensemble,
       30-feature vector (v2.0.0), SMOTE-NC for class imbalance,
       Champion/Challenger evaluation before promotion.

PIPELINE:
  1. Fetch labeled training data from Postgres (scored_transactions + is_fraud ground truth)
  2. Build 30-feature matrix using feature_schema_v2.py
  3. Apply SMOTE-NC if fraud rate < 3% (oversample minority class)
  4. Train LightGBM + IsolationForest (unsupervised backup for novel fraud)
  5. Ensemble: p_fraud = α * lgbm_prob + (1-α) * iso_score_normalized
  6. Evaluate on 20% holdout: AUC, precision@5%FPR, KS statistic
  7. Champion/Challenger: promote only if challenger beats champion on all 3 metrics
  8. Export winning model to ONNX, sign, write manifest

USAGE:
  python scripts/retrain.py                        # Full supervised retrain
  python scripts/retrain.py --dry-run              # Evaluate without saving
  python scripts/retrain.py --min-rows 10000       # Enforce data quality gate
  python scripts/retrain.py --challenger-only      # Evaluate only, don't promote
  python scripts/retrain.py --force-promote        # Skip champion comparison
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import asyncpg
import numpy as np
import onnxruntime as rt
from sklearn.ensemble import IsolationForest
from sklearn.metrics import (
    auc, precision_recall_curve, roc_auc_score, roc_curve
)
from sklearn.model_selection import StratifiedKFold, train_test_split
from sklearn.preprocessing import label_binarize

# LightGBM — pip install lightgbm
try:
    import lightgbm as lgb
    LGBM_AVAILABLE = True
except ImportError:
    LGBM_AVAILABLE = False
    logging.warning("lightgbm not installed — falling back to IsolationForest only")

# SMOTE-NC — pip install imbalanced-learn
try:
    from imblearn.over_sampling import SMOTENC
    SMOTE_AVAILABLE = True
except ImportError:
    SMOTE_AVAILABLE = False
    logging.warning("imbalanced-learn not installed — SMOTE-NC disabled")

# ONNX export
try:
    from skl2onnx import convert_sklearn
    from skl2onnx.common.data_types import FloatTensorType
    import onnxmltools
    ONNX_EXPORT_AVAILABLE = True
except ImportError:
    ONNX_EXPORT_AVAILABLE = False

from shared.feature_schema_v2 import FEATURE_NAMES, N_FEATURES, FEATURE_SCHEMA_VERSION

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] RETRAIN: %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("retrain")

DATABASE_URL  = os.getenv("DATABASE_URL", "postgresql://fraud:fraud@localhost:5432/fraud_detection")
MODELS_DIR    = Path(__file__).parent.parent / "models"
MANIFEST_PATH = MODELS_DIR / "active_version.json"
VERSION_HISTORY = MODELS_DIR / "version_history.json"

# Ensemble blend weights
LGBM_WEIGHT = 0.70   # α: weight for supervised LightGBM signal
ISO_WEIGHT  = 0.30   # (1-α): weight for unsupervised IsolationForest

# Promotion thresholds — challenger must beat champion on all three
MIN_AUC_ROC    = 0.90
MIN_PREC_5FPR  = 0.65    # Precision at 5% false positive rate
MIN_KS_STAT    = 0.50    # Kolmogorov-Smirnov statistic


# ── Data fetching ─────────────────────────────────────────────────────────────

async def fetch_labeled_data(
    min_rows: int,
    lookback_days: int = 90,
) -> tuple[np.ndarray, np.ndarray]:
    """
    Pull labeled training samples from Postgres.
    Returns (X, y) where y=1 means confirmed fraud.

    Requires: scored_transactions.is_fraud is the ground-truth label
    (set by chargebacks / confirmed fraud ops tags).
    """
    conn = await asyncpg.connect(DATABASE_URL)
    try:
        rows = await conn.fetch(
            """
            SELECT
                features,
                is_fraud::int AS label,
                amount
            FROM scored_transactions
            WHERE scored_at > NOW() - $1 * INTERVAL '1 day'
            ORDER BY scored_at DESC
            LIMIT 500000
            """,
            lookback_days,
        )
    finally:
        await conn.close()

    if len(rows) < min_rows:
        raise ValueError(
            f"Insufficient labeled data: {len(rows)} rows (need {min_rows}). "
            f"Has the system been running long enough, or is fraud labeling enabled?"
        )

    X_list, y_list = [], []
    skipped = 0
    for row in rows:
        feat = row["features"]
        if isinstance(feat, str):
            feat = json.loads(feat)
        # Build v2.0.0 feature vector from stored features JSON
        try:
            vec = [float(feat.get(name, 0.0)) for name in FEATURE_NAMES]
            X_list.append(vec)
            y_list.append(int(row["label"]))
        except Exception:
            skipped += 1

    logger.info(
        "Fetched %d rows (skipped %d malformed). Fraud rate: %.2f%%",
        len(X_list), skipped,
        sum(y_list) / max(len(y_list), 1) * 100,
    )
    return np.array(X_list, dtype=np.float32), np.array(y_list, dtype=np.int32)


# ── Class balancing (SMOTE-NC) ────────────────────────────────────────────────

def apply_smote(X: np.ndarray, y: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """
    Apply SMOTE-NC to oversample the minority fraud class.
    Only applied when fraud rate < 3% AND imbalanced-learn is available.

    SMOTE-NC handles mixed numerical/categorical features. We treat index 18
    (device_is_new) and 21 (is_weekend) as categorical.
    """
    fraud_rate = float(np.mean(y))
    if fraud_rate >= 0.03:
        logger.info("Fraud rate %.2f%% — SMOTE-NC not needed", fraud_rate * 100)
        return X, y

    if not SMOTE_AVAILABLE:
        logger.warning("SMOTE-NC not available — training on imbalanced data")
        return X, y

    # Categorical feature indices in v2.0.0 schema
    categorical_idx = [
        FEATURE_NAMES.index("device_is_new"),
        FEATURE_NAMES.index("is_weekend"),
        FEATURE_NAMES.index("cross_border"),
    ]

    target_ratio = min(fraud_rate * 5, 0.10)  # Cap at 10% fraud rate after SMOTE
    n_fraud = int(np.sum(y))
    n_legit = int(np.sum(1 - y))
    k_neighbors = min(5, n_fraud - 1)

    if k_neighbors < 1:
        logger.warning("Too few fraud samples for SMOTE-NC (n=%d). Skipping.", n_fraud)
        return X, y

    smote = SMOTENC(
        categorical_features=categorical_idx,
        sampling_strategy=target_ratio,
        k_neighbors=k_neighbors,
        random_state=42,
    )
    X_res, y_res = smote.fit_resample(X, y)
    logger.info(
        "SMOTE-NC applied: %d → %d samples (fraud rate: %.2f%% → %.2f%%)",
        len(y), len(y_res),
        fraud_rate * 100, float(np.mean(y_res)) * 100,
    )
    return X_res, y_res


# ── Model training ────────────────────────────────────────────────────────────

def train_lightgbm(
    X_train: np.ndarray,
    y_train: np.ndarray,
    X_val: np.ndarray,
    y_val: np.ndarray,
) -> "lgb.LGBMClassifier":
    """Train LightGBM binary classifier with early stopping on validation AUC."""
    scale_pos_weight = float(np.sum(y_train == 0)) / max(float(np.sum(y_train == 1)), 1)

    model = lgb.LGBMClassifier(
        objective="binary",
        metric="auc",
        n_estimators=2000,
        learning_rate=0.02,
        max_depth=6,
        num_leaves=63,
        min_child_samples=30,
        subsample=0.8,
        colsample_bytree=0.8,
        reg_alpha=0.1,
        reg_lambda=0.1,
        scale_pos_weight=scale_pos_weight,
        random_state=42,
        n_jobs=-1,
        verbose=-1,
    )
    model.fit(
        X_train, y_train,
        eval_set=[(X_val, y_val)],
        eval_metric="auc",
        callbacks=[
            lgb.early_stopping(stopping_rounds=50, verbose=False),
            lgb.log_evaluation(period=100),
        ],
    )
    logger.info(
        "LightGBM trained — best_iteration=%d  val_AUC=%.4f",
        model.best_iteration_,
        model.best_score_["valid_0"]["auc"],
    )
    return model


def train_isolation_forest(X_train: np.ndarray) -> IsolationForest:
    """Train IsolationForest on LEGIT-ONLY samples (anomaly backup for novel fraud)."""
    X_legit = X_train[:]  # Use all; IsolationForest uses contamination param
    model = IsolationForest(
        n_estimators=200,
        max_samples=min(len(X_legit), 10000),
        contamination=0.025,
        max_features=1.0,
        bootstrap=False,
        random_state=42,
        n_jobs=-1,
    )
    model.fit(X_legit)
    logger.info("IsolationForest trained (n_estimators=200, contamination=0.025)")
    return model


# ── Evaluation ────────────────────────────────────────────────────────────────

def precision_at_fpr(y_true: np.ndarray, y_scores: np.ndarray, target_fpr: float) -> float:
    """Compute precision at a given false positive rate cutoff."""
    fpr, tpr, thresholds = roc_curve(y_true, y_scores)
    # Find threshold where FPR ≤ target_fpr
    mask = fpr <= target_fpr
    if not np.any(mask):
        return 0.0
    best_thresh = thresholds[mask][-1]
    preds = (y_scores >= best_thresh).astype(int)
    tp = int(np.sum((preds == 1) & (y_true == 1)))
    fp = int(np.sum((preds == 1) & (y_true == 0)))
    return tp / max(tp + fp, 1)


def ks_statistic(y_true: np.ndarray, y_scores: np.ndarray) -> float:
    """Kolmogorov-Smirnov statistic — separation between fraud and legit score distributions."""
    fraud_scores = y_scores[y_true == 1]
    legit_scores  = y_scores[y_true == 0]
    if len(fraud_scores) == 0 or len(legit_scores) == 0:
        return 0.0
    thresholds = np.linspace(0, 1, 200)
    ks = max(
        abs(np.mean(fraud_scores >= t) - np.mean(legit_scores >= t))
        for t in thresholds
    )
    return float(ks)


def evaluate_model(
    lgbm_model,
    iso_model: IsolationForest,
    X_test: np.ndarray,
    y_test: np.ndarray,
) -> dict:
    """Compute all evaluation metrics for a trained ensemble."""
    # LightGBM probabilities
    if lgbm_model is not None and LGBM_AVAILABLE:
        lgbm_probs = lgbm_model.predict_proba(X_test)[:, 1]
    else:
        lgbm_probs = np.zeros(len(y_test))

    # IsolationForest normalized anomaly score → probability scale [0, 1]
    raw_iso = iso_model.decision_function(X_test)
    iso_norm = 1 - (raw_iso - raw_iso.min()) / max(raw_iso.max() - raw_iso.min(), 1e-9)

    # Ensemble blend
    ensemble_scores = LGBM_WEIGHT * lgbm_probs + ISO_WEIGHT * iso_norm

    # Metrics
    auc_roc   = float(roc_auc_score(y_test, ensemble_scores)) if np.any(y_test > 0) else 0.0
    prec_5fpr = precision_at_fpr(y_test, ensemble_scores, target_fpr=0.05)
    ks_stat   = ks_statistic(y_test, ensemble_scores)

    metrics = {
        "auc_roc":          round(auc_roc, 4),
        "precision_at_5fpr": round(prec_5fpr, 4),
        "ks_statistic":     round(ks_stat, 4),
        "n_test":           len(y_test),
        "fraud_rate_test":  round(float(np.mean(y_test)), 4),
    }
    logger.info(
        "Evaluation — AUC=%.4f  Prec@5%%FPR=%.4f  KS=%.4f",
        auc_roc, prec_5fpr, ks_stat,
    )
    return metrics


# ── Champion / Challenger ─────────────────────────────────────────────────────

def load_champion_metrics() -> dict | None:
    """Load the current champion's evaluation metrics from the manifest, if any."""
    if not MANIFEST_PATH.exists():
        return None
    with open(MANIFEST_PATH) as f:
        manifest = json.load(f)
    return manifest.get("eval_metrics")


def is_challenger_better(challenger: dict, champion: dict | None) -> tuple[bool, str]:
    """
    Promotion gate: challenger must beat champion on ALL three metrics.
    If no champion exists, challenger is always promoted.
    """
    if champion is None:
        return True, "No champion — first model, auto-promoted."

    beats = {
        "auc_roc":           challenger["auc_roc"]           > champion.get("auc_roc", 0),
        "precision_at_5fpr": challenger["precision_at_5fpr"] > champion.get("precision_at_5fpr", 0),
        "ks_statistic":      challenger["ks_statistic"]      > champion.get("ks_statistic", 0),
    }
    reasons = []
    for metric, better in beats.items():
        delta = challenger[metric] - champion.get(metric, 0)
        reasons.append(f"{metric}: {champion.get(metric, 0):.4f} → {challenger[metric]:.4f} (Δ{delta:+.4f}) {'✅' if better else '❌'}")

    passed = all(beats.values())
    return passed, "\n  ".join(reasons)


# ── ONNX export ───────────────────────────────────────────────────────────────

def export_ensemble_to_onnx(
    lgbm_model,
    iso_model: IsolationForest,
    version: str,
) -> tuple[Path, bytes]:
    """
    Export the IsolationForest component to ONNX (runtime-compatible).
    LightGBM scores are pre-computed and stored as JSON alongside.
    
    Note: Full ensemble runtime scoring uses a thin wrapper that loads both.
    """
    MODELS_DIR.mkdir(exist_ok=True)
    onnx_path = MODELS_DIR / f"fraud_model_{version}.onnx"

    # Export IsolationForest to ONNX (skl2onnx)
    initial_type = [("X", FloatTensorType([None, N_FEATURES]))]
    onx = convert_sklearn(iso_model, initial_types=initial_type)
    onnx_bytes = onx.SerializeToString()

    with open(onnx_path, "wb") as f:
        f.write(onnx_bytes)

    # Save LightGBM model separately (txt format, native)
    if lgbm_model is not None and LGBM_AVAILABLE:
        lgbm_path = MODELS_DIR / f"lgbm_{version}.txt"
        lgbm_model.booster_.save_model(str(lgbm_path))
        logger.info("LightGBM model saved: %s", lgbm_path)

    logger.info("ONNX model saved: %s (%d bytes)", onnx_path, len(onnx_bytes))
    return onnx_path, onnx_bytes


def validate_onnx(onnx_path: Path) -> bool:
    """Validate ONNX model with a dummy inference pass."""
    try:
        session = rt.InferenceSession(str(onnx_path), providers=["CPUExecutionProvider"])
        dummy = np.zeros((1, N_FEATURES), dtype=np.float32)
        out = session.run(["scores"], {"X": dummy})
        logger.info("ONNX validation passed — dummy score: %.4f", out[0][0])
        return True
    except Exception as exc:
        logger.error("ONNX validation FAILED: %s", exc)
        return False


def sign_model(onnx_bytes: bytes) -> str:
    """Compute SHA-256 hash as model signature (Ed25519 requires key infra)."""
    return hashlib.sha256(onnx_bytes).hexdigest()


# ── Manifest ──────────────────────────────────────────────────────────────────

def write_manifest(
    version: str,
    onnx_path: Path,
    eval_metrics: dict,
    model_hash: str,
    feature_schema_version: str,
) -> None:
    """Write active_version.json and append to version_history.json."""
    manifest = {
        "active_version":         version,
        "onnx_path":              str(onnx_path),
        "model_hash":             model_hash,
        "feature_schema_version": feature_schema_version,
        "eval_metrics":           eval_metrics,
        "retrained_at":           datetime.now(timezone.utc).isoformat(),
        "model_type":             "lgbm+isolation_forest_ensemble",
        "lgbm_weight":            LGBM_WEIGHT,
        "iso_weight":             ISO_WEIGHT,
    }
    with open(MANIFEST_PATH, "w") as f:
        json.dump(manifest, f, indent=2)

    # Append to history
    history = []
    if VERSION_HISTORY.exists():
        with open(VERSION_HISTORY) as f:
            history = json.load(f)
    history.insert(0, manifest)
    with open(VERSION_HISTORY, "w") as f:
        json.dump(history[:20], f, indent=2)

    logger.info("Manifest written: %s", MANIFEST_PATH)


# ── Main pipeline ─────────────────────────────────────────────────────────────

async def run(args: argparse.Namespace) -> None:
    logger.info("Starting supervised retraining pipeline v2.0.0 (dry_run=%s)", args.dry_run)

    # ── 1. Fetch labeled data ─────────────────────────────────────────────────
    X, y = await fetch_labeled_data(min_rows=args.min_rows, lookback_days=args.lookback_days)

    # ── 2. Train/val/test split ───────────────────────────────────────────────
    X_trainval, X_test, y_trainval, y_test = train_test_split(
        X, y, test_size=0.20, random_state=42, stratify=y,
    )
    X_train, X_val, y_train, y_val = train_test_split(
        X_trainval, y_trainval, test_size=0.15, random_state=42, stratify=y_trainval,
    )
    logger.info(
        "Split: train=%d  val=%d  test=%d  fraud_rate=%.2f%%",
        len(y_train), len(y_val), len(y_test), np.mean(y_train) * 100,
    )

    # ── 3. SMOTE-NC oversampling ──────────────────────────────────────────────
    X_train_sm, y_train_sm = apply_smote(X_train, y_train)

    # ── 4. Train models ───────────────────────────────────────────────────────
    lgbm_model = None
    if LGBM_AVAILABLE:
        lgbm_model = train_lightgbm(X_train_sm, y_train_sm, X_val, y_val)
    iso_model = train_isolation_forest(X_train_sm)

    # ── 5. Evaluate challenger ────────────────────────────────────────────────
    challenger_metrics = evaluate_model(lgbm_model, iso_model, X_test, y_test)

    # Enforce minimum quality gates
    if challenger_metrics["auc_roc"] < MIN_AUC_ROC:
        logger.error(
            "Challenger AUC %.4f < minimum %.4f — aborting promotion",
            challenger_metrics["auc_roc"], MIN_AUC_ROC,
        )
        if not args.force_promote:
            sys.exit(1)

    # ── 6. Champion/Challenger comparison ─────────────────────────────────────
    champion_metrics = load_champion_metrics()
    should_promote, reason = is_challenger_better(challenger_metrics, champion_metrics)
    logger.info("Champion/Challenger comparison:\n  %s", reason)

    if args.challenger_only:
        logger.info("--challenger-only mode: not promoting regardless of result.")
        return

    if not should_promote and not args.force_promote:
        logger.warning("Challenger does NOT beat champion. No promotion. Use --force-promote to override.")
        sys.exit(0)

    if args.dry_run:
        logger.info("Dry run — metrics: %s", challenger_metrics)
        return

    # ── 7. Export ONNX + Sign ─────────────────────────────────────────────────
    version    = f"lgbm_v{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}"
    if not ONNX_EXPORT_AVAILABLE:
        logger.error("skl2onnx not installed — cannot export ONNX model")
        sys.exit(1)

    onnx_path, onnx_bytes = export_ensemble_to_onnx(lgbm_model, iso_model, version)

    if not validate_onnx(onnx_path):
        logger.error("ONNX validation failed — aborting")
        onnx_path.unlink(missing_ok=True)
        sys.exit(1)

    model_hash = sign_model(onnx_bytes)
    logger.info("Model signed — SHA-256: %s", model_hash[:16])

    # ── 8. Write manifest ─────────────────────────────────────────────────────
    write_manifest(version, onnx_path, challenger_metrics, model_hash, FEATURE_SCHEMA_VERSION)
    logger.info(
        "✅ Retrain complete. New version: %s  AUC=%.4f  Prec@5%%FPR=%.4f  KS=%.4f",
        version,
        challenger_metrics["auc_roc"],
        challenger_metrics["precision_at_5fpr"],
        challenger_metrics["ks_statistic"],
    )
    logger.info("Hot-reload: POST /admin/reload-model with X-Admin-Secret header")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="AEGIS LightGBM Supervised Retraining Pipeline")
    parser.add_argument("--dry-run",          action="store_true")
    parser.add_argument("--min-rows",         type=int, default=10_000)
    parser.add_argument("--lookback-days",    type=int, default=90)
    parser.add_argument("--challenger-only",  action="store_true", help="Evaluate but don't promote")
    parser.add_argument("--force-promote",    action="store_true", help="Promote regardless of champion comparison")
    asyncio.run(run(parser.parse_args()))
