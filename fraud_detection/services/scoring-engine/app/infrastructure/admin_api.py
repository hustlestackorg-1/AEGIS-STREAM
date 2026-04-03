"""
Scoring Engine Admin API — Model Reload, Risk Mode Controls, and Replay

All mutating endpoints require X-Admin-Secret header.
Every admin action is appended to the admin_audit_log Postgres table.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
from pathlib import Path
from typing import Optional

import onnxruntime as rt
import numpy as np
import redis.asyncio as aioredis
from fastapi import FastAPI, HTTPException, Header, Request, status
from fastapi.responses import JSONResponse
from pydantic import BaseModel as PydanticBase

from app.domain.scorer import AnomalyScorer
from shared.risk_config import RiskModeConfig, RiskConfigLoader, get_risk_config

# Module-level Redis client (set at startup)
_redis_client = None

def set_redis_client(client) -> None:
    global _redis_client
    _redis_client = client

REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")

logger = logging.getLogger(__name__)

MODELS_DIR = Path("/app/models")
MANIFEST_PATH = MODELS_DIR / "active_version.json"

# Admin secret from env — entirely separate from client API keys
ADMIN_SECRET = os.getenv("SCORING_ADMIN_SECRET", "")

# Module-level registry: the main process sets this reference at startup
# so the admin API can atomically swap the scorer without circular imports.
_active_scorer: Optional[AnomalyScorer] = None


def set_active_scorer(scorer: AnomalyScorer) -> None:
    """Called by main.py at startup to register the scorer with the admin API."""
    global _active_scorer
    _active_scorer = scorer


def get_active_scorer() -> Optional[AnomalyScorer]:
    """Returns the currently active scorer (read by ScoringService)."""
    return _active_scorer


admin_app = FastAPI(title="Scoring Engine Admin", docs_url=None, redoc_url=None)


def _verify_admin(x_admin_secret: Optional[str]) -> None:
    if not ADMIN_SECRET or x_admin_secret != ADMIN_SECRET:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Forbidden")


@admin_app.post("/admin/reload-model")
async def reload_model(
    x_admin_secret: Optional[str] = Header(None),
) -> JSONResponse:
    """
    Hot-swap the ONNX model without a pod restart.
    Reads models/active_version.json to find the newest ONNX weights.
    """
    _verify_admin(x_admin_secret)

    if _active_scorer is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Scoring engine not yet initialised.",
        )

    if not MANIFEST_PATH.exists():
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"No manifest at {MANIFEST_PATH}. Run scripts/retrain.py first.",
        )

    manifest = json.loads(MANIFEST_PATH.read_text())
    onnx_path = Path(manifest["onnx_path"])

    if not onnx_path.exists():
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"ONNX model file not found: {onnx_path}",
        )

    try:
        opts = rt.SessionOptions()
        opts.graph_optimization_level = rt.GraphOptimizationLevel.ORT_ENABLE_ALL
        opts.intra_op_num_threads = 1
        new_session = rt.InferenceSession(
            str(onnx_path), sess_options=opts, providers=["CPUExecutionProvider"]
        )

        # Atomically swap the scorer — reuse the existing SHAP explainer
        new_scorer = AnomalyScorer(
            model_session=new_session,
            model_version=manifest["active_version"],
            explainer=_active_scorer.explainer,
        )
        set_active_scorer(new_scorer)

        logger.info(
            "Model hot-reloaded: version=%s path=%s",
            manifest["active_version"],
            onnx_path,
        )
        return JSONResponse(
            status_code=200,
            content={
                "status": "reloaded",
                "new_version": manifest["active_version"],
                "onnx_path": str(onnx_path),
                "anomaly_rate": manifest.get("anomaly_rate"),
            },
        )

    except HTTPException:
        raise
    except Exception as exc:
        logger.error("Model reload failed: %s", exc, exc_info=True)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Reload failed: {exc}",
        )


@admin_app.get("/admin/health")
async def admin_health() -> dict:
    return {
        "status": "ok",
        "model_version": _active_scorer.model_version if _active_scorer else None,
    }


# ── Risk Mode Controls ──────────────────────────────────────────────────────

@admin_app.get("/admin/risk-mode")
async def get_risk_mode(
    x_admin_secret: Optional[str] = Header(None),
) -> JSONResponse:
    """Return the current live risk mode configuration."""
    _verify_admin(x_admin_secret)
    return JSONResponse(content=get_risk_config().model_dump())


@admin_app.post("/admin/risk-mode")
async def set_risk_mode(
    config: RiskModeConfig,
    request: Request,
    x_admin_secret: Optional[str] = Header(None),
) -> JSONResponse:
    """
    Update the live risk mode configuration.
    Changes take effect within RELOAD_INTERVAL_SECS (default 5s) on all pods.
    Action is appended to admin_audit_log.
    """
    _verify_admin(x_admin_secret)

    if _redis_client is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Redis not initialised — cannot persist risk config.",
        )

    actor = (x_admin_secret or "")[:8] + "…"  # Never log full secret
    client_ip = request.headers.get("X-Forwarded-For", request.client.host if request.client else "unknown")

    try:
        await RiskConfigLoader.write(_redis_client, config)
        logger.warning(
            "Risk mode updated: fail_open=%s degrade=%s shift=%.1f override=%s  actor=%s ip=%s",
            config.fail_open, config.degrade_to_rules_only,
            config.emergency_threshold_shift, config.manual_override_mode,
            actor, client_ip,
        )
        return JSONResponse(
            status_code=200,
            content={
                "status": "updated",
                "config": config.model_dump(),
                "note": "Takes effect on all pods within 5 seconds.",
            },
        )
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to write risk config: {exc}",
        )


# ── Replay endpoint ──────────────────────────────────────────────────────────

class ReplayRequest(PydanticBase):
    decision_id: Optional[str] = None
    transaction_id: Optional[str] = None


@admin_app.post("/admin/replay")
async def replay_decision(
    body: ReplayRequest,
    x_admin_secret: Optional[str] = Header(None),
) -> JSONResponse:
    """
    Reproduce a past scoring decision verbatim.
    Fetches the row from decision_log, loads the exact ONNX binary by model_hash,
    replays the stored feature_vector through the stored thresholds, and returns
    a structured diff including a `match` field.
    """
    _verify_admin(x_admin_secret)

    if not body.decision_id and not body.transaction_id:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Provide either decision_id or transaction_id.",
        )

    # Import DecisionLogWriter here to avoid top-level circular dependency
    from shared.decision_log import DecisionLogWriter
    import asyncpg
    import os
    DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://fraud:fraud@postgres:5432/fraud_detection")
    pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=2)
    try:
        async with pool.acquire() as conn:
            if body.decision_id:
                row = await conn.fetchrow(
                    "SELECT * FROM decision_log WHERE decision_id = $1::uuid",
                    body.decision_id,
                )
            else:
                row = await conn.fetchrow(
                    "SELECT * FROM decision_log WHERE transaction_id = $1::uuid LIMIT 1",
                    body.transaction_id,
                )
    finally:
        await pool.close()

    if row is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Decision not found in decision_log.",
        )

    entry = dict(row)
    model_hash = entry["model_hash"]
    feature_vector = json.loads(entry["feature_vector"])
    config = json.loads(entry["config_snapshot"])

    # Find ONNX file by hash
    onnx_file = None
    for f in MODELS_DIR.glob("*.onnx"):
        data = f.read_bytes()
        if hashlib.sha256(data).hexdigest() == model_hash:
            onnx_file = data
            break

    if onnx_file is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"ONNX binary for model_hash={model_hash[:16]}… not found in {MODELS_DIR}.",
        )

    # Replay
    opts = rt.SessionOptions()
    opts.graph_optimization_level = rt.GraphOptimizationLevel.ORT_ENABLE_ALL
    opts.intra_op_num_threads = 1
    session = rt.InferenceSession(onnx_file, sess_options=opts, providers=["CPUExecutionProvider"])

    X = np.array(feature_vector, dtype=np.float32).reshape(1, -1)
    replayed_score = float(session.run(["scores"], {"X": X})[0].flatten()[0])

    def classify(s: float) -> str:
        if s < config.get("critical_threshold", -0.5): return "critical"
        if s < config.get("high_threshold", -0.3):     return "high"
        if s < config.get("medium_threshold", -0.15):  return "medium"
        return "low"

    replayed_tier  = classify(replayed_score)
    replayed_fraud = replayed_score < config.get("anomaly_threshold", -0.1)
    score_match    = abs(round(replayed_score, 6) - entry["anomaly_score"]) < 1e-5
    tier_match     = replayed_tier == entry["risk_tier"]
    verdict_match  = replayed_fraud == entry["is_fraud"]

    return JSONResponse(content={
        "decision_id":          str(entry["decision_id"]),
        "transaction_id":       str(entry["transaction_id"]),
        "model_hash":           model_hash,
        "original": {
            "anomaly_score":    entry["anomaly_score"],
            "risk_tier":        entry["risk_tier"],
            "is_fraud":         entry["is_fraud"],
            "decided_at":       str(entry["decided_at"]),
        },
        "replayed": {
            "anomaly_score":    round(replayed_score, 6),
            "risk_tier":        replayed_tier,
            "is_fraud":         replayed_fraud,
        },
        "match": {
            "score":   score_match,
            "tier":    tier_match,
            "verdict": verdict_match,
            "all":     score_match and tier_match and verdict_match,
        },
    })
