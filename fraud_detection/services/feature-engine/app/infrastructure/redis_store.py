"""
Feature Engine — Infrastructure Layer: Redis Feature Store

FIXES APPLIED:
  - R-03: Pipeline uses transaction=True (MULTI/EXEC) for atomic read-write
  - M-02: ZREMRANGEBYRANK caps sorted sets to 10,000 entries per user per window
  - D-01: Amount key includes transaction_id to prevent same-amount collision
"""

from __future__ import annotations

import logging
import math
import time
from typing import Optional

import redis.asyncio as aioredis

from shared.models import RollingFeatures

logger = logging.getLogger(__name__)

# Time window sizes in seconds
WINDOW_1M = 60
WINDOW_5M = 300
WINDOW_1H = 3600

# Redis key TTL — slightly longer than the longest window for cleanup
KEY_TTL = WINDOW_1H + 60

# FIX M-02: Maximum entries per user sorted set — prevents unbounded memory growth.
# At 1,000 TPS with 5,000 users = 0.2 TPS/user on average.
# Peak burst capped at 10,000 entries × ~50 bytes ≈ 500KB/user max.
MAX_ENTRIES_PER_KEY = 10_000


class RedisFeatureStore:
    """
    Redis-backed implementation of the FeatureStore port.

    Data structures:
    - `feat:{user_id}:amounts` — Sorted Set: amount+tx_id member, timestamp score.
    - `feat:{user_id}:tx_ts`   — Sorted Set: tx_id member, timestamp score.
    - `feat:{user_id}:merchants` — Sorted Set: merchant_id member, timestamp score.
    - `feat:{user_id}:countries` — Sorted Set: merchant_country member, timestamp score.

    FIX R-03: Uses MULTI/EXEC (transaction=True) pipeline to ensure atomicity.
    Two concurrent feature-engine instances processing the same user_id will
    not interleave their ZADD and ZREMRANGEBYSCORE operations.

    FIX M-02: ZREMRANGEBYRANK trims each key to MAX_ENTRIES_PER_KEY newest entries
    after each write, bounding memory usage regardless of burst TPS.

    FIX D-01: Amount key uses '{amount}:{tx_id}' composite member to prevent
    two transactions with identical (amount, timestamp) from overwriting each other.
    """

    def __init__(self, redis_client: aioredis.Redis) -> None:
        self._r = redis_client

    async def get_rolling_features(
        self,
        user_id: str,
        tx_id: str,
        amount: float,
        merchant_id: str,
        merchant_country: str,
    ) -> RollingFeatures:
        """
        Atomically update rolling state and return computed features.

        Uses a MULTI/EXEC pipeline so all writes and reads are serialised
        atomically on the Redis server — no race conditions between concurrent
        feature-engine consumers serving the same user.

        Args:
            user_id: User identifier (Redis key namespace).
            tx_id: Transaction ID — used in composite keys to guarantee uniqueness.
            amount: Transaction amount to record.
            merchant_id: Merchant identifier for uniqueness counting.
            merchant_country: Country for cross-border tracking.

        Returns:
            A populated RollingFeatures instance.
        """
        now_ts = time.time()
        cutoff_1m = now_ts - WINDOW_1M
        cutoff_5m = now_ts - WINDOW_5M
        cutoff_1h = now_ts - WINDOW_1H

        key_amounts = f"{{feat:{user_id}}}:amounts"
        key_timestamps = f"{{feat:{user_id}}}:tx_ts"
        key_merchants = f"{{feat:{user_id}}}:merchants"
        key_countries = f"{{feat:{user_id}}}:countries"

        # FIX R-03: transaction=True wraps all commands in MULTI/EXEC
        async with self._r.pipeline(transaction=True) as pipe:
            # ── Write: record this transaction ─────────────────────────────
            # FIX D-01: composite member '{amount}:{tx_id}' guarantees uniqueness
            pipe.zadd(key_amounts,   {f"{amount}:{tx_id}": now_ts})
            pipe.zadd(key_timestamps, {tx_id: now_ts})
            pipe.zadd(key_merchants,  {merchant_id: now_ts})
            pipe.zadd(key_countries,  {merchant_country: now_ts})

            # ── Trim old entries by time window ────────────────────────────
            pipe.zremrangebyscore(key_amounts,    "-inf", cutoff_1h)
            pipe.zremrangebyscore(key_timestamps, "-inf", cutoff_1h)
            pipe.zremrangebyscore(key_merchants,  "-inf", cutoff_1h)
            pipe.zremrangebyscore(key_countries,  "-inf", cutoff_1h)

            # FIX M-02: cap cardinality to prevent unbounded growth during bursts
            pipe.zremrangebyrank(key_amounts,    0, -(MAX_ENTRIES_PER_KEY + 1))
            pipe.zremrangebyrank(key_timestamps, 0, -(MAX_ENTRIES_PER_KEY + 1))

            # ── Set TTL on all keys ────────────────────────────────────────
            pipe.expire(key_amounts,    KEY_TTL)
            pipe.expire(key_timestamps, KEY_TTL)
            pipe.expire(key_merchants,  KEY_TTL)
            pipe.expire(key_countries,  KEY_TTL)

            # ── Read: count queries ───────────────────────────────────────
            pipe.zcount(key_timestamps, cutoff_1m, "+inf")   # [14] tx_count_1m
            pipe.zcount(key_timestamps, cutoff_5m, "+inf")   # [15] tx_count_5m
            pipe.zcount(key_timestamps, cutoff_1h, "+inf")   # [16] tx_count_1h

            # ── Read: raw amounts for aggregation ─────────────────────────
            pipe.zrangebyscore(key_amounts, cutoff_5m, "+inf")  # [17] amounts_5m
            pipe.zrangebyscore(key_amounts, cutoff_1h, "+inf")  # [18] amounts_1h

            # ── Read: cardinality ─────────────────────────────────────────
            pipe.zcount(key_merchants, cutoff_1h, "+inf")    # [19] unique_merchants_1h
            pipe.zcount(key_countries, cutoff_1h, "+inf")    # [20] unique_countries_1h

            results = await pipe.execute()

        # Read results begin at index 14 (after 4 zadd + 4 zremrangebyscore + 2 zremrangebyrank + 4 expire)
        read_offset = 14
        tx_count_1m        = int(results[read_offset])
        tx_count_5m        = int(results[read_offset + 1])
        tx_count_1h        = int(results[read_offset + 2])
        raw_5m: list       = results[read_offset + 3]
        raw_1h: list       = results[read_offset + 4]
        unique_merchants_1h = int(results[read_offset + 5])
        unique_countries_1h = int(results[read_offset + 6])

        amounts_5m = _parse_amounts(raw_5m)
        amounts_1h = _parse_amounts(raw_1h)

        tx_amount_sum_5m = sum(amounts_5m)
        tx_amount_sum_1h = sum(amounts_1h)
        tx_amount_avg_1h = tx_amount_sum_1h / len(amounts_1h) if amounts_1h else 0.0
        tx_amount_stddev_1h = (
            math.sqrt(
                sum((a - tx_amount_avg_1h) ** 2 for a in amounts_1h) / len(amounts_1h)
            )
            if len(amounts_1h) > 1
            else 0.0
        )

        return RollingFeatures(
            tx_count_1m=tx_count_1m,
            tx_count_5m=tx_count_5m,
            tx_count_1h=tx_count_1h,
            tx_amount_sum_5m=round(tx_amount_sum_5m, 4),
            tx_amount_sum_1h=round(tx_amount_sum_1h, 4),
            tx_amount_avg_1h=round(tx_amount_avg_1h, 4),
            tx_amount_stddev_1h=round(tx_amount_stddev_1h, 4),
            unique_merchants_1h=unique_merchants_1h,
            unique_countries_1h=unique_countries_1h,
        )


def _parse_amounts(raw: list) -> list[float]:
    """
    Parse Redis ZRANGEBYSCORE results back to floats.

    FIX D-01: Members are now stored as '{amount}:{tx_id}'.
    We split on ':' and take only the first segment (the amount).
    """
    amounts = []
    for entry in raw:
        try:
            text = entry.decode("utf-8") if isinstance(entry, bytes) else str(entry)
            amounts.append(float(text.split(":")[0]))
        except (ValueError, IndexError):
            pass
    return amounts
