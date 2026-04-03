"""
shared/graph_feature_store.py — Graph Feature Redis Pre-fetch

Pre-fetches account-graph features (PageRank, cluster membership, hop distance)
from Redis for the feature-engine hot path.

Graph features are computed by scripts/graph_feature_pipeline.py (daily batch)
and stored in Redis with a 25-hour TTL (refreshed daily with 1h margin).

Redis key format:
  graph:account:{account_id}  →  HSET with all graph feature fields

Feature-engine calls get_graph_features() on each transaction arrival.
Missing keys return safe defaults (worst-case: no graph signal).
"""

from __future__ import annotations

import logging
import os
from typing import Optional

logger = logging.getLogger(__name__)

REDIS_GRAPH_TTL = 25 * 3600   # 25 hours
GRAPH_KEY_PREFIX = "graph:account:"

# Safe defaults when graph features are unavailable (fail-open)
GRAPH_FEATURE_DEFAULTS: dict[str, float] = {
    "beneficiary_pagerank":           0.0,
    "account_cluster_id_encoded":    -1.0,    # -1 = not clustered / unknown
    "hop_distance_from_known_fraud":  5.0,    # 5 = no path found (max cap)
    "in_degree_beneficiary":          0.0,
    "out_degree_sender":              0.0,
    "shared_device_count":            0.0,
}


class GraphFeatureStore:
    """
    Thin Redis wrapper for graph feature pre-fetch.
    Initialise once per service; call get_graph_features() per transaction.
    """

    def __init__(self, redis_client) -> None:
        self._redis = redis_client

    async def get_graph_features(self, account_id: str) -> dict[str, float]:
        """
        Fetch graph features for account_id from Redis.
        Returns GRAPH_FEATURE_DEFAULTS if key not found or Redis unavailable.
        """
        try:
            raw = await self._redis.hgetall(f"{GRAPH_KEY_PREFIX}{account_id}")
            if not raw:
                return dict(GRAPH_FEATURE_DEFAULTS)
            return {
                k: float(v) for k, v in raw.items()
                if k in GRAPH_FEATURE_DEFAULTS
            }
        except Exception as exc:
            logger.warning(
                "Graph feature pre-fetch failed for %s (non-fatal): %s",
                account_id, exc,
            )
            return dict(GRAPH_FEATURE_DEFAULTS)

    async def set_graph_features(
        self,
        account_id: str,
        features: dict[str, float],
    ) -> None:
        """Write graph features for one account (called by graph_feature_pipeline.py)."""
        key = f"{GRAPH_KEY_PREFIX}{account_id}"
        try:
            await self._redis.hset(key, mapping={k: str(v) for k, v in features.items()})
            await self._redis.expire(key, REDIS_GRAPH_TTL)
        except Exception as exc:
            logger.error("Failed to write graph features for %s: %s", account_id, exc)

    async def bulk_set_graph_features(
        self,
        account_features: dict[str, dict[str, float]],
        batch_size: int = 500,
    ) -> int:
        """
        Bulk-write graph features for many accounts (pipeline mode).
        Called by graph_feature_pipeline.py after daily batch computation.
        Returns count of accounts written.
        """
        written = 0
        account_ids = list(account_features.keys())
        for i in range(0, len(account_ids), batch_size):
            batch = account_ids[i : i + batch_size]
            pipe = self._redis.pipeline()
            for account_id in batch:
                key = f"{GRAPH_KEY_PREFIX}{account_id}"
                feats = account_features[account_id]
                pipe.hset(key, mapping={k: str(v) for k, v in feats.items()})
                pipe.expire(key, REDIS_GRAPH_TTL)
            try:
                await pipe.execute()
                written += len(batch)
            except Exception as exc:
                logger.error("Bulk graph write batch %d failed: %s", i, exc)
        return written
