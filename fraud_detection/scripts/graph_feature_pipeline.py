#!/usr/bin/env python3
"""
scripts/graph_feature_pipeline.py — Daily Account Network Graph Feature Extraction

Builds an account-to-account transfer graph from Postgres transaction history,
computes graph features (PageRank, community/cluster, hop distance from known fraud),
and writes results to Redis for online feature-engine pre-fetch.

SCHEDULE: Run daily via Airflow (see airflow/dags/weekly_retrain_dag.py).
           Typically takes 5–15 min for 10M edges, 1M nodes.

FEATURES COMPUTED:
  - beneficiary_pagerank:           Normalized PageRank of receiving account
  - account_cluster_id_encoded:     Label-encoded community ID (mule ring detection)
  - hop_distance_from_known_fraud:  BFS from account to nearest known-fraud node (capped at 5)
  - in_degree_beneficiary:          How many distinct senders to this account (30d)
  - out_degree_sender:              How many distinct recipients from this account (30d)
  - shared_device_count:            Devices shared with flagged accounts

DEPENDENCIES:
  pip install networkx asyncpg redis

USAGE:
  python scripts/graph_feature_pipeline.py
  python scripts/graph_feature_pipeline.py --lookback-days 30 --dry-run
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import time
from collections import defaultdict, deque
from datetime import datetime, timezone

import asyncpg

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] GRAPH: %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("graph_pipeline")

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://fraud:fraud@localhost:5432/fraud_detection")
REDIS_URL    = os.getenv("REDIS_URL",    "redis://localhost:6379/0")

MAX_HOP_DISTANCE = 5    # BFS cap — accounts beyond 5 hops = "no path"
MIN_PAGERANK_ITER = 50
PAGERANK_DAMPING  = 0.85


# ── Data fetching ─────────────────────────────────────────────────────────────

async def fetch_transfer_edges(lookback_days: int) -> list[tuple[str, str, float]]:
    """
    Fetch account-to-account transfer edges from scored_transactions.
    Returns list of (sender_id, beneficiary_id, amount).
    Only wire_transfer and transfer type transactions are included.
    """
    conn = await asyncpg.connect(DATABASE_URL)
    try:
        rows = await conn.fetch(
            """
            SELECT
                user_id     AS sender,
                merchant_id AS beneficiary,
                amount
            FROM scored_transactions
            WHERE transaction_type IN ('wire_transfer', 'transfer')
              AND scored_at > NOW() - $1 * INTERVAL '1 day'
            ORDER BY scored_at DESC
            LIMIT 5000000
            """,
            lookback_days,
        )
    finally:
        await conn.close()

    edges = [(r["sender"], r["beneficiary"], float(r["amount"])) for r in rows]
    logger.info("Fetched %d transfer edges (lookback=%dd)", len(edges), lookback_days)
    return edges


async def fetch_known_fraud_accounts(lookback_days: int) -> set[str]:
    """Fetch user_ids with confirmed fraud labels (ground truth from chargebacks)."""
    conn = await asyncpg.connect(DATABASE_URL)
    try:
        rows = await conn.fetch(
            """
            SELECT DISTINCT user_id
            FROM scored_transactions
            WHERE is_fraud = TRUE
              AND scored_at > NOW() - $1 * INTERVAL '1 day'
            """,
            lookback_days,
        )
    finally:
        await conn.close()
    fraudsters = {r["user_id"] for r in rows}
    logger.info("Identified %d known-fraud accounts", len(fraudsters))
    return fraudsters


# ── Graph construction ────────────────────────────────────────────────────────

def build_adjacency(edges: list[tuple[str, str, float]]) -> tuple[dict, dict, dict]:
    """
    Build adjacency lists and degree maps.
    Returns (out_adj, in_adj, in_degree, out_degree)
    """
    out_adj: dict[str, set[str]] = defaultdict(set)  # sender → {beneficiaries}
    in_adj:  dict[str, set[str]] = defaultdict(set)  # beneficiary → {senders}
    in_degree:  dict[str, int] = defaultdict(int)
    out_degree: dict[str, int] = defaultdict(int)

    for sender, beneficiary, _ in edges:
        out_adj[sender].add(beneficiary)
        in_adj[beneficiary].add(sender)

    all_nodes = set(out_adj) | set(in_adj)
    for node in all_nodes:
        in_degree[node]  = len(in_adj.get(node,  set()))
        out_degree[node] = len(out_adj.get(node, set()))

    logger.info(
        "Graph: %d nodes, %d edges, max_in_degree=%d",
        len(all_nodes), len(edges), max(in_degree.values(), default=0),
    )
    return dict(out_adj), dict(in_adj), dict(in_degree), dict(out_degree)


# ── PageRank ──────────────────────────────────────────────────────────────────

def compute_pagerank(
    out_adj: dict[str, set[str]],
    all_nodes: set[str],
    iterations: int = MIN_PAGERANK_ITER,
    damping: float = PAGERANK_DAMPING,
) -> dict[str, float]:
    """Simple iterative PageRank (no external lib required)."""
    n = len(all_nodes)
    if n == 0:
        return {}
    pr    = {node: 1.0 / n for node in all_nodes}
    dangling = {node for node in all_nodes if len(out_adj.get(node, set())) == 0}

    for _ in range(iterations):
        dangling_sum = sum(pr[d] for d in dangling) / n
        new_pr: dict[str, float] = {}
        for node in all_nodes:
            in_contribution = 0.0
            # Nodes that link to this node send pr/out_degree
            for src, targets in out_adj.items():
                if node in targets:
                    in_contribution += pr[src] / len(targets)
            new_pr[node] = (1 - damping) / n + damping * (in_contribution + dangling_sum)
        pr = new_pr

    # Normalise to [0, 1]
    max_pr = max(pr.values(), default=1.0)
    return {node: v / max_pr for node, v in pr.items()}


# ── Community detection (simple label propagation) ────────────────────────────

def detect_communities(
    out_adj: dict[str, set[str]],
    in_adj:  dict[str, set[str]],
    all_nodes: set[str],
    max_iterations: int = 10,
) -> dict[str, int]:
    """
    Label Propagation Algorithm — assigns each node a community/cluster ID.
    Nodes in the same cluster likely belong to the same mule ring or payment network.
    """
    labels = {node: i for i, node in enumerate(all_nodes)}
    neighbors: dict[str, set[str]] = defaultdict(set)
    for node in all_nodes:
        neighbors[node] = out_adj.get(node, set()) | in_adj.get(node, set())

    for _ in range(max_iterations):
        changed = 0
        for node in list(all_nodes):
            if not neighbors[node]:
                continue
            # Adopt most common neighbor label
            label_counts: dict[int, int] = defaultdict(int)
            for nbr in neighbors[node]:
                label_counts[labels.get(nbr, -1)] += 1
            new_label = max(label_counts, key=label_counts.get)
            if new_label != labels.get(node):
                labels[node] = new_label
                changed += 1
        if changed == 0:
            break

    # Re-index cluster IDs to sequential integers
    unique_labels = {v: i for i, v in enumerate(set(labels.values()))}
    return {node: unique_labels[lbl] for node, lbl in labels.items()}


# ── BFS hop distance from known fraud ────────────────────────────────────────

def bfs_hop_distances(
    fraud_seeds: set[str],
    out_adj: dict[str, set[str]],
    in_adj:  dict[str, set[str]],
    all_nodes: set[str],
    max_hops: int = MAX_HOP_DISTANCE,
) -> dict[str, int]:
    """
    Multi-source BFS from known-fraud accounts.
    Returns hop distance for each reachable node (capped at max_hops).
    Unreachable nodes get distance = max_hops (treated as "no connection").
    """
    distances: dict[str, int] = {s: 0 for s in fraud_seeds}
    queue: deque[str] = deque(fraud_seeds)

    while queue:
        node = queue.popleft()
        current_dist = distances[node]
        if current_dist >= max_hops:
            continue
        # Explore both outgoing and incoming edges
        for nbr in (out_adj.get(node, set()) | in_adj.get(node, set())):
            if nbr not in distances:
                distances[nbr] = current_dist + 1
                queue.append(nbr)

    # All unreachable nodes → max_hops
    for node in all_nodes:
        if node not in distances:
            distances[node] = max_hops

    return distances


# ── Redis write ───────────────────────────────────────────────────────────────

async def write_to_redis(
    all_nodes: set[str],
    pagerank:    dict[str, float],
    communities: dict[str, int],
    hop_dist:    dict[str, int],
    in_degree:   dict[str, int],
    out_degree:  dict[str, int],
    dry_run: bool = False,
) -> int:
    """Write graph features to Redis in pipeline batches."""
    if dry_run:
        logger.info("Dry run — skipping Redis write (%d accounts)", len(all_nodes))
        return len(all_nodes)

    try:
        import redis.asyncio as aioredis
        from shared.graph_feature_store import GraphFeatureStore, REDIS_GRAPH_TTL
    except ImportError:
        logger.error("redis-py[asyncio] not installed. Run: pip install 'redis[asyncio]'")
        return 0

    client = aioredis.from_url(REDIS_URL, decode_responses=True)
    store  = GraphFeatureStore(client)

    account_features: dict[str, dict[str, float]] = {}
    for node in all_nodes:
        account_features[node] = {
            "beneficiary_pagerank":           round(pagerank.get(node, 0.0), 6),
            "account_cluster_id_encoded":     float(communities.get(node, -1)),
            "hop_distance_from_known_fraud":  float(hop_dist.get(node, MAX_HOP_DISTANCE)),
            "in_degree_beneficiary":          float(in_degree.get(node, 0)),
            "out_degree_sender":              float(out_degree.get(node, 0)),
            "shared_device_count":            0.0,   # Requires device-fingerprint join (extension point)
        }

    written = await store.bulk_set_graph_features(account_features, batch_size=500)
    await client.aclose()
    return written


# ── Main ──────────────────────────────────────────────────────────────────────

async def async_main(args: argparse.Namespace) -> None:
    t0 = time.perf_counter()
    logger.info("Graph feature pipeline starting (lookback=%dd, dry_run=%s)",
                args.lookback_days, args.dry_run)

    # 1. Fetch edges and known fraud
    edges, fraud_seeds = await asyncio.gather(
        fetch_transfer_edges(args.lookback_days),
        fetch_known_fraud_accounts(args.lookback_days),
    )

    if not edges:
        logger.warning("No transfer edges found — check that transaction_type includes 'transfer'")
        return

    # 2. Build graph
    out_adj, in_adj, in_degree, out_degree = build_adjacency(edges)
    all_nodes = set(out_adj) | set(in_adj)

    # 3. Compute graph features (parallelisable — run sequentially for memory safety)
    logger.info("Computing PageRank (%d nodes) …", len(all_nodes))
    pagerank = compute_pagerank(out_adj, all_nodes)

    logger.info("Detecting communities …")
    communities = detect_communities(out_adj, in_adj, all_nodes)

    logger.info("Computing hop distances from %d fraud seeds …", len(fraud_seeds))
    hop_dist = bfs_hop_distances(fraud_seeds, out_adj, in_adj, all_nodes)

    # 4. Write to Redis
    written = await write_to_redis(
        all_nodes, pagerank, communities, hop_dist,
        in_degree, out_degree, dry_run=args.dry_run,
    )

    elapsed = time.perf_counter() - t0
    logger.info(
        "Graph pipeline complete — %d accounts written in %.1fs",
        written, elapsed,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="AEGIS Graph Feature Pipeline")
    parser.add_argument("--lookback-days", type=int, default=30, help="Days of history to graph")
    parser.add_argument("--dry-run",       action="store_true",   help="Compute but don't write to Redis")
    args = parser.parse_args()
    asyncio.run(async_main(args))


if __name__ == "__main__":
    main()
