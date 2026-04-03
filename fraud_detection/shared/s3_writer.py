"""
shared/s3_writer.py — Async S3 + Parquet Raw Event Sink

Raw transaction events are written to S3 as Parquet files (append-only).
No raw event data is written to Postgres — Postgres stores only scored results.

Storage layout:
  s3://{bucket}/raw-events/year={YYYY}/month={MM}/day={DD}/hour={HH}/
      part-{worker_id}-{timestamp}.parquet

Parquet schema: matches RawTransaction fields exactly.
Batches are flushed every FLUSH_INTERVAL_SECS or FLUSH_BATCH_SIZE records.

Dependencies: aioboto3, pyarrow
"""

from __future__ import annotations

import asyncio
import io
import logging
import os
import time
from datetime import datetime, timezone
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)

S3_BUCKET          = os.getenv("RAW_EVENTS_S3_BUCKET", "aegis-raw-events")
S3_PREFIX          = os.getenv("RAW_EVENTS_S3_PREFIX", "raw-events")
AWS_REGION         = os.getenv("AWS_REGION", "us-east-1")
FLUSH_BATCH_SIZE   = int(os.getenv("S3_FLUSH_BATCH_SIZE", "1000"))
FLUSH_INTERVAL_SEC = int(os.getenv("S3_FLUSH_INTERVAL_SEC", "30"))

# Parquet schema — mirrors RawTransaction model v1.0.0
RAW_SCHEMA = pa.schema([
    pa.field("transaction_id",   pa.string()),
    pa.field("user_id",          pa.string()),
    pa.field("merchant_id",      pa.string()),
    pa.field("amount",           pa.float64()),
    pa.field("currency",         pa.string()),
    pa.field("transaction_type", pa.string()),
    pa.field("location_country", pa.string()),
    pa.field("timestamp",        pa.timestamp("us", tz="UTC")),
    pa.field("ingested_at",      pa.timestamp("us", tz="UTC")),
])


def _s3_key(worker_id: int) -> str:
    now = datetime.now(timezone.utc)
    return (
        f"{S3_PREFIX}/"
        f"year={now.year}/month={now.month:02d}/"
        f"day={now.day:02d}/hour={now.hour:02d}/"
        f"part-{worker_id}-{int(now.timestamp()*1000)}.parquet"
    )


def _to_parquet_bytes(rows: list[dict[str, Any]]) -> bytes:
    """Serialise a list of raw event dicts to Parquet bytes in memory."""
    now_ts = datetime.now(timezone.utc)
    arrays = {
        "transaction_id":   [r.get("transaction_id", "") for r in rows],
        "user_id":          [r.get("user_id", "") for r in rows],
        "merchant_id":      [r.get("merchant_id", "") for r in rows],
        "amount":           [float(r.get("amount", 0)) for r in rows],
        "currency":         [r.get("currency", "USD") for r in rows],
        "transaction_type": [r.get("transaction_type", "") for r in rows],
        "location_country": [r.get("location_country", "") for r in rows],
        "timestamp":        [r.get("timestamp", now_ts) for r in rows],
        "ingested_at":      [now_ts] * len(rows),
    }
    table = pa.table(arrays, schema=RAW_SCHEMA)
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    return buf.getvalue()


class S3RawEventWriter:
    """
    Async S3 Parquet writer with batching and periodic flush.
    Instantiate once per service; call write() on every raw event.
    """

    def __init__(self, worker_id: int = 0) -> None:
        self._worker_id = worker_id
        self._buffer: list[dict] = []
        self._last_flush = time.monotonic()
        self._s3 = None   # initialised lazily on first flush

    async def _get_client(self):
        if self._s3 is not None:
            return self._s3
        try:
            import aioboto3
            session = aioboto3.Session()
            self._s3 = session.client("s3", region_name=AWS_REGION)
        except ImportError:
            logger.warning("aioboto3 not installed — S3 writes will be NOOP (dev mode)")
            self._s3 = None
        return self._s3

    async def write(self, raw_event: dict) -> None:
        """Buffer a raw event. Flushes automatically when batch/time threshold reached."""
        self._buffer.append(raw_event)
        elapsed = time.monotonic() - self._last_flush
        if len(self._buffer) >= FLUSH_BATCH_SIZE or elapsed >= FLUSH_INTERVAL_SEC:
            await self.flush()

    async def flush(self) -> None:
        """Flush the current buffer to S3 as a single Parquet file."""
        if not self._buffer:
            return

        batch = list(self._buffer)
        self._buffer.clear()
        self._last_flush = time.monotonic()

        try:
            parquet_bytes = _to_parquet_bytes(batch)
            key = _s3_key(self._worker_id)
            client = await self._get_client()
            if client is not None:
                async with client as s3:
                    await s3.put_object(
                        Bucket=S3_BUCKET,
                        Key=key,
                        Body=parquet_bytes,
                        ContentType="application/octet-stream",
                        ServerSideEncryption="aws:kms",    # KMS encryption at rest
                    )
                logger.debug(
                    "S3 flush: %d events → s3://%s/%s (%d bytes)",
                    len(batch), S3_BUCKET, key, len(parquet_bytes),
                )
            else:
                # Dev mode: log but don't fail
                logger.debug("S3 (NOOP dev mode): would write %d events", len(batch))
        except Exception as exc:
            logger.error("S3 flush failed (non-fatal): %s", exc, exc_info=True)
            # Re-buffer on failure so events aren't lost
            self._buffer = batch + self._buffer
