"""
Alert API — Infrastructure Layer: Postgres Repository + FastAPI entrypoint

FIXES APPLIED:
  - S-01: CORS restricted to ALLOWED_ORIGINS env var — no wildcard
  - S-03: API key authentication on all alert endpoints
  - S-04: user_id query param sanitised with max_length + regex constraint
  - A-02: GET /alerts/{alert_id} now queries by primary key — correct and O(1)
  - A-03: /health probes Postgres connectivity — returns 503 on failure
  - A-05: Pool max_size=20, acquire timeout=2s
"""

from __future__ import annotations

import logging
import os
import re
from contextlib import asynccontextmanager
from datetime import datetime
from typing import AsyncIterator, List, Optional

import asyncpg
from fastapi import Depends, FastAPI, HTTPException, Query, Security, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi.security.api_key import APIKeyHeader
from prometheus_client import Counter, Histogram, make_asgi_app

from app.application.alert_service import AlertQueryService
from shared.models import FraudAlert, RiskTier

logger = logging.getLogger(__name__)

DATABASE_URL = os.getenv(
    "DATABASE_URL", "postgresql://fraud:fraud@postgres:5432/fraud_detection"
)

# FIX S-01: configurable allowed origins — no wildcard
_raw_origins = os.getenv("ALLOWED_ORIGINS", "")
ALLOWED_ORIGINS: list[str] = [o.strip() for o in _raw_origins.split(",") if o.strip()] or []

# FIX S-03: API key auth
_raw_keys = os.getenv("API_KEYS", "")
VALID_API_KEYS: set[str] = {k.strip() for k in _raw_keys.split(",") if k.strip()}
API_KEY_HEADER = APIKeyHeader(name="X-API-Key", auto_error=True)

# FIX S-04: valid user_id pattern — alphanumeric + dash/underscore, max 128 chars
_USER_ID_PATTERN = re.compile(r"^[a-zA-Z0-9_\-]{1,128}$")

ALERT_QUERY_COUNTER = Counter("alert_api_queries_total", "Total alert API queries", ["status"])
ALERT_QUERY_LATENCY = Histogram(
    "alert_api_query_duration_seconds", "Alert query latency",
    buckets=[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25],
)

_state: dict = {}


async def verify_api_key(api_key: str = Security(API_KEY_HEADER)) -> None:
    """FIX S-03: Authenticate all endpoints via X-API-Key header."""
    if not VALID_API_KEYS:
        raise HTTPException(status_code=403, detail="API key authentication not configured")
    if api_key not in VALID_API_KEYS:
        raise HTTPException(status_code=403, detail="Invalid or missing API key")


class PostgresAlertRepository:
    """asyncpg-based repository implementing the AlertRepository port."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def fetch_alerts(
        self, *, risk_tier, user_id, since, limit, offset
    ) -> List[FraudAlert]:
        conditions, args = _build_conditions(risk_tier, user_id, since)
        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        query = f"""
            SELECT alert_id, transaction_id, user_id, amount, currency,
                   risk_tier, anomaly_score, alerted_at, reason
            FROM fraud_alerts
            {where}
            ORDER BY alerted_at DESC
            LIMIT ${len(args)+1} OFFSET ${len(args)+2}
        """
        args += [limit, offset]
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(query, *args)
        return [FraudAlert(**dict(row)) for row in rows]

    async def count_alerts(self, *, risk_tier, user_id, since) -> int:
        conditions, args = _build_conditions(risk_tier, user_id, since)
        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        async with self._pool.acquire() as conn:
            return await conn.fetchval(f"SELECT COUNT(*) FROM fraud_alerts {where}", *args)

    # FIX A-02: direct primary-key lookup — O(1), uses the PK index
    async def fetch_by_id(self, alert_id: str) -> Optional[FraudAlert]:
        """Retrieve a single fraud alert by its UUID primary key."""
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(
                """SELECT alert_id, transaction_id, user_id, amount, currency,
                          risk_tier, anomaly_score, alerted_at, reason
                   FROM fraud_alerts WHERE alert_id = $1""",
                alert_id,
            )
        return FraudAlert(**dict(row)) if row else None


def _build_conditions(risk_tier, user_id, since):
    conditions, args = [], []
    if risk_tier:
        args.append(risk_tier)
        conditions.append(f"risk_tier = ${len(args)}")
    if user_id:
        args.append(user_id)
        conditions.append(f"user_id = ${len(args)}")
    if since:
        args.append(since)
        conditions.append(f"alerted_at >= ${len(args)}")
    return conditions, args


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    # FIX A-05: pool max_size=20, acquire timeout=2s
    pool = await asyncpg.create_pool(
        DATABASE_URL, min_size=5, max_size=20, command_timeout=3, timeout=2.0
    )
    _state["pool"] = pool
    _state["repo"] = PostgresAlertRepository(pool)
    _state["service"] = AlertQueryService(_state["repo"])
    logger.info("Alert API initialised")
    yield
    await pool.close()


app = FastAPI(
    title="Fraud Detection — Alert API",
    version="1.1.0",
    description="Query endpoint for fraud alerts. Requires X-API-Key authentication.",
    lifespan=lifespan,
)

# FIX S-01: no wildcard CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS,
    allow_credentials=True,
    allow_methods=["GET"],
    allow_headers=["X-API-Key"],
)
app.mount("/metrics", make_asgi_app())


@app.get("/alerts", summary="List fraud alerts", dependencies=[Depends(verify_api_key)])
@ALERT_QUERY_LATENCY.time()
async def list_alerts(
    risk_tier: Optional[RiskTier] = Query(None),
    # FIX S-04: sanitised user_id param with pattern + length constraint
    user_id: Optional[str] = Query(None, max_length=128, regex=r"^[a-zA-Z0-9_\-]+$"),
    since: Optional[datetime] = Query(None),
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
):
    """Return paginated fraud alerts. Requires X-API-Key header."""
    try:
        svc: AlertQueryService = _state["service"]
        result = await svc.list_alerts(
            risk_tier=risk_tier, user_id=user_id, since=since, limit=limit, offset=offset
        )
        ALERT_QUERY_COUNTER.labels(status="success").inc()
        return result
    except Exception as exc:
        ALERT_QUERY_COUNTER.labels(status="error").inc()
        logger.error("Alert query failed", extra={"error": str(exc)}, exc_info=True)
        raise


@app.get("/alerts/{alert_id}", summary="Get alert by ID", dependencies=[Depends(verify_api_key)])
async def get_alert(alert_id: str):
    """
    FIX A-02: Retrieve a single fraud alert by its UUID.
    Uses a direct primary-key lookup (O(1)) instead of scanning the table.
    """
    repo: PostgresAlertRepository = _state["repo"]
    alert = await repo.fetch_by_id(alert_id)
    if not alert:
        raise HTTPException(status_code=404, detail="Alert not found")
    return alert.dict()


@app.get("/health", summary="Dependency-aware health check")
async def health():
    """
    FIX A-03: Probes Postgres connectivity — returns 503 if db unreachable.
    """
    checks: dict[str, str] = {}
    pool: asyncpg.Pool = _state.get("pool")
    if pool is None:
        checks["postgres"] = "not_initialised"
    else:
        try:
            async with pool.acquire(timeout=1.0) as conn:
                await conn.fetchval("SELECT 1")
            checks["postgres"] = "ok"
        except Exception as exc:
            checks["postgres"] = f"error: {exc}"

    healthy = all(v == "ok" for v in checks.values())
    return JSONResponse(
        content={"status": "ok" if healthy else "degraded", "checks": checks},
        status_code=200 if healthy else 503,
    )
