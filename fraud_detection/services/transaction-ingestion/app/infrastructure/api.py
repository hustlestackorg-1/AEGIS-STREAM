"""
Transaction Ingestion — Infrastructure Layer

Kafka producer adapter and FastAPI application entrypoint.

FIXES APPLIED:
  - S-01: CORS restricted to configurable ALLOWED_ORIGINS env var (no wildcard)
  - S-03: API key authentication via X-API-Key header (shared secret)
  - A-03: /health now probes Kafka metadata — returns 503 on failure
"""

from __future__ import annotations

import logging
import os
from contextlib import asynccontextmanager
from typing import AsyncIterator

from fastapi import Depends, FastAPI, HTTPException, Request, Security, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi.security.api_key import APIKeyHeader
from prometheus_client import Counter, Histogram, make_asgi_app
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.errors import RateLimitExceeded
from slowapi.util import get_remote_address

from app.application.ingestion_service import IngestionService
from shared.kafka_client import TOPIC_TRANSACTIONS_RAW, build_producer
from shared.models import RawTransaction

logger = logging.getLogger(__name__)

# ── Prometheus metrics ──────────────────────────────────────────────────────
INGEST_COUNTER = Counter(
    "ingestion_transactions_total",
    "Total transactions received by the ingestion API",
    ["status"],
)
INGEST_LATENCY = Histogram(
    "ingestion_request_duration_seconds",
    "End-to-end HTTP request latency for the ingestion endpoint",
    buckets=[0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.15, 0.25, 0.5],
)

# ── Config ──────────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
RATE_LIMIT = os.getenv("INGEST_RATE_LIMIT", "1500/second")

# FIX S-01: Drive allowed origins from environment — NO wildcard default
_raw_origins = os.getenv("ALLOWED_ORIGINS", "")
ALLOWED_ORIGINS: list[str] = [o.strip() for o in _raw_origins.split(",") if o.strip()] or []

# FIX S-03: API key authentication
_raw_keys = os.getenv("API_KEYS", "")
VALID_API_KEYS: set[str] = {k.strip() for k in _raw_keys.split(",") if k.strip()}
API_KEY_HEADER = APIKeyHeader(name="X-API-Key", auto_error=True)


async def verify_api_key(api_key: str = Security(API_KEY_HEADER)) -> None:
    """Dependency: validates X-API-Key header against the configured key set."""
    if not VALID_API_KEYS:
        logger.warning("API_KEYS env var is empty — all requests will be rejected")
        raise HTTPException(status_code=403, detail="API key authentication not configured")
    if api_key not in VALID_API_KEYS:
        raise HTTPException(status_code=403, detail="Invalid or missing API key")


# ── Rate Limiter ─────────────────────────────────────────────────────────────
limiter = Limiter(key_func=get_remote_address, default_limits=[RATE_LIMIT])

_state: dict = {}


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Manage Kafka producer lifecycle tied to FastAPI app lifetime."""
    producer = await build_producer(KAFKA_BOOTSTRAP)
    _state["producer"] = producer
    _state["service"] = IngestionService(producer=KafkaTransactionProducer(producer))
    logger.info("Ingestion service initialised")
    yield
    await producer.stop()
    logger.info("Kafka producer stopped")


app = FastAPI(
    title="Fraud Detection — Transaction Ingestion API",
    version="1.1.0",
    description="High-throughput transaction ingestion endpoint. Validates and forwards to Kafka.",
    lifespan=lifespan,
)
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)

# FIX S-01: Restricted CORS — no wildcard
app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS,
    allow_credentials=True,
    allow_methods=["POST"],
    allow_headers=["X-API-Key", "Content-Type"],
)

metrics_app = make_asgi_app()
app.mount("/metrics", metrics_app)


# ── Kafka producer adapter ───────────────────────────────────────────────────

class KafkaTransactionProducer:
    """Adapter: wraps AIOKafkaProducer to satisfy the TransactionProducer port."""

    def __init__(self, producer) -> None:
        self._producer = producer

    async def publish(self, transaction: RawTransaction) -> None:
        await self._producer.send(
            TOPIC_TRANSACTIONS_RAW,
            value=transaction.dict(),
            key=transaction.user_id,
        )


# ── API Routes ───────────────────────────────────────────────────────────────

@app.post(
    "/transactions",
    status_code=status.HTTP_202_ACCEPTED,
    summary="Ingest a single transaction",
    response_description="Transaction accepted for async processing",
    dependencies=[Depends(verify_api_key)],  # FIX S-03: authentication required
)
@limiter.limit(RATE_LIMIT)
@INGEST_LATENCY.time()
async def ingest_transaction(request: Request, payload: RawTransaction):
    """
    Accept a validated RawTransaction and publish to the raw Kafka topic.

    Requires X-API-Key header. Returns HTTP 202 (Accepted) to signal async
    processing — scoring has not completed when this returns.
    """
    try:
        service: IngestionService = _state["service"]
        tx_id = await service.ingest(payload)
        INGEST_COUNTER.labels(status="success").inc()
        return {"transaction_id": tx_id, "status": "accepted"}
    except Exception as exc:
        INGEST_COUNTER.labels(status="error").inc()
        logger.error("Ingestion failed", extra={"error": str(exc)}, exc_info=True)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Unable to publish transaction. Retry with exponential backoff.",
        ) from exc


@app.get("/health", summary="Health check with real dependency probing")
async def health():
    """
    FIX A-03: Probes Kafka connectivity — returns 503 if broker unreachable.
    Used by Kubernetes liveness/readiness probes.
    """
    checks: dict[str, str] = {}

    producer = _state.get("producer")
    if producer is None:
        checks["kafka"] = "not_initialised"
    else:
        try:
            # Fetch broker metadata to verify live connectivity
            await producer.client.fetch_all_metadata()
            checks["kafka"] = "ok"
        except Exception as exc:
            checks["kafka"] = f"error: {exc}"

    healthy = all(v == "ok" for v in checks.values())
    return JSONResponse(
        content={"status": "ok" if healthy else "degraded", "checks": checks},
        status_code=200 if healthy else 503,
    )
