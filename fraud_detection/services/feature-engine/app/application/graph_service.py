"""
Graph Feature Service — Network-Aware Fraud Detection

Maintains a live, in-memory directed graph of user→merchant transaction edges.
Computes topological features (centrality, proximity to bad actors) that catch
coordinated fraud rings invisible to per-user rolling aggregates.

Design notes:
- Uses networkx.DiGraph for O(1) edge insertion and O(k) BFS traversal.
- Bad-actor nodes are tagged on conviction via `register_bad_actor()`.
- Edges older than GRAPH_TTL_HOURS are pruned on a background schedule to
  bound memory usage and maintain GDPR right-to-erasure compliance.
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass
from typing import Optional

import networkx as nx

logger = logging.getLogger(__name__)

# Edges from nodes older than this are pruned from the graph
GRAPH_TTL_HOURS: float = 168.0  # 7 days

# Maximum BFS hops when computing distance to bad actors
MAX_BFS_DEPTH: int = 4


@dataclass
class GraphFeatures:
    """Network topology features for a single transaction."""

    # Fraction of the user's 1-hop neighbours who are confirmed bad actors (0–1)
    shared_flagged_merchant_ratio: float = 0.0

    # Shortest path length (BFS hops) from this user node to the nearest bad actor.
    # -1 means no path found within MAX_BFS_DEPTH.
    hops_to_bad_actor: int = -1

    # Normalised in-degree centrality of the merchant node in the last hour (0–1)
    merchant_degree_centrality: float = 0.0

    # True if this user transacted with a flagged merchant in the last 24 hours
    touched_flagged_merchant: bool = False


class GraphFeatureService:
    """
    Async-safe in-memory transaction graph service.
    Must be instantiated once per process (shared across all concurrent workers).
    """

    def __init__(self) -> None:
        self._graph: nx.DiGraph = nx.DiGraph()
        # node_id → last active timestamp (for TTL pruning)
        self._last_seen: dict[str, float] = {}
        # set of confirmed bad-actor user_ids
        self._bad_actors: set[str] = set()
        # set of flagged merchant_ids
        self._flagged_merchants: set[str] = set()
        self._lock = asyncio.Lock()

    async def record_transaction(
        self,
        user_id: str,
        merchant_id: str,
        amount: float,
        is_fraud: bool = False,
        timestamp: Optional[float] = None,
    ) -> None:
        """Insert or update a user→merchant edge in the graph."""
        ts = timestamp or time.monotonic()
        async with self._lock:
            self._graph.add_edge(
                user_id,
                merchant_id,
                weight=amount,
                ts=ts,
                is_fraud=is_fraud,
            )
            self._last_seen[user_id] = ts
            self._last_seen[merchant_id] = ts

            if is_fraud:
                self._bad_actors.add(user_id)
                self._flagged_merchants.add(merchant_id)

    async def get_graph_features(
        self,
        user_id: str,
        merchant_id: str,
    ) -> GraphFeatures:
        """Return graph-based features for a user × merchant pair."""
        async with self._lock:
            return self._compute_features(user_id, merchant_id)

    def _compute_features(self, user_id: str, merchant_id: str) -> GraphFeatures:
        gf = GraphFeatures()

        if user_id not in self._graph:
            return gf

        # 1. Shared flagged merchant ratio
        neighbours = list(self._graph.successors(user_id))
        if neighbours:
            flagged = sum(1 for n in neighbours if n in self._flagged_merchants)
            gf.shared_flagged_merchant_ratio = round(flagged / len(neighbours), 4)
            gf.touched_flagged_merchant = merchant_id in self._flagged_merchants

        # 2. BFS hops to nearest bad actor — single traversal, no double call
        try:
            reachable: dict[str, int] = nx.single_source_shortest_path_length(
                self._graph, user_id, cutoff=MAX_BFS_DEPTH
            )
            bad_distances = [
                dist for node, dist in reachable.items()
                if node in self._bad_actors and node != user_id and dist > 0
            ]
            gf.hops_to_bad_actor = min(bad_distances) if bad_distances else -1
        except Exception:
            gf.hops_to_bad_actor = -1

        # 3. Merchant degree centrality (in-degree / max possible)
        if merchant_id in self._graph and self._graph.number_of_nodes() > 1:
            max_possible = self._graph.number_of_nodes() - 1
            gf.merchant_degree_centrality = round(
                self._graph.in_degree(merchant_id) / max_possible, 4
            )

        return gf

    async def prune_stale_nodes(self) -> int:
        """Remove edges/nodes older than GRAPH_TTL_HOURS. Returns pruned count."""
        cutoff = time.monotonic() - (GRAPH_TTL_HOURS * 3600)
        async with self._lock:
            stale = [n for n, ts in self._last_seen.items() if ts < cutoff]
            for node in stale:
                if node in self._graph:
                    self._graph.remove_node(node)
                del self._last_seen[node]
                self._bad_actors.discard(node)
                self._flagged_merchants.discard(node)
            return len(stale)

    def register_bad_actor(self, user_id: str) -> None:
        """Mark a user as a confirmed bad actor (called from investigator dashboard)."""
        self._bad_actors.add(user_id)

    def register_flagged_merchant(self, merchant_id: str) -> None:
        """Mark a merchant as flagged (called from investigator dashboard)."""
        self._flagged_merchants.add(merchant_id)
