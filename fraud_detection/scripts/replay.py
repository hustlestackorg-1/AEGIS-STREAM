"""
scripts/replay.py — Deterministic Decision Replay CLI

Reproduces any past fraud scoring decision byte-for-byte using the
immutable data stored in the decision_log table.

Usage:
  python scripts/replay.py --decision-id <uuid>
  python scripts/replay.py --transaction-id <uuid>
  python scripts/replay.py --decision-id <uuid> --assert-match
  python scripts/replay.py --decision-id <uuid> --json        # machine-readable output

Exit codes:
  0 — Decision replayed successfully and matches original (or --assert-match not set)
  1 — Replay produced a DIFFERENT result from the original (determinism violation)
  2 — Decision not found in decision_log
  3 — ONNX model binary not available for the stored model_hash
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import sys
from pathlib import Path

import asyncpg
import numpy as np
import onnxruntime as rt

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://fraud:fraud@localhost:5432/fraud_detection")
MODELS_DIR = Path(os.getenv("MODELS_DIR", "./models"))


# ── ANSI helpers ────────────────────────────────────────────────────────────

def _green(s: str) -> str: return f"\033[92m{s}\033[0m"
def _red(s:   str) -> str: return f"\033[91m{s}\033[0m"
def _yellow(s: str) -> str: return f"\033[93m{s}\033[0m"
def _bold(s:  str) -> str: return f"\033[1m{s}\033[0m"


# ── Core replay logic ────────────────────────────────────────────────────────

async def _fetch_decision(pool: asyncpg.Pool, decision_id: str | None, tx_id: str | None) -> dict | None:
    async with pool.acquire() as conn:
        if decision_id:
            row = await conn.fetchrow(
                "SELECT * FROM decision_log WHERE decision_id = $1::uuid",
                decision_id,
            )
        else:
            row = await conn.fetchrow(
                "SELECT * FROM decision_log WHERE transaction_id = $1::uuid LIMIT 1",
                tx_id,
            )
    return dict(row) if row else None


def _load_model_for_hash(model_hash: str) -> rt.InferenceSession:
    """
    Locate the ONNX binary for a specific model_hash.
    Searches MODELS_DIR for any .onnx file matching the hash.
    """
    for onnx_file in MODELS_DIR.glob("*.onnx"):
        data = onnx_file.read_bytes()
        if hashlib.sha256(data).hexdigest() == model_hash:
            opts = rt.SessionOptions()
            opts.graph_optimization_level = rt.GraphOptimizationLevel.ORT_ENABLE_ALL
            opts.intra_op_num_threads = 1
            return rt.InferenceSession(data, sess_options=opts, providers=["CPUExecutionProvider"])
    raise FileNotFoundError(
        f"No ONNX file in {MODELS_DIR} matches model_hash={model_hash[:16]}…\n"
        "Ensure the model binary is present in the MODELS_DIR directory.\n"
        "If the model was rebuilt, this old decision cannot be replayed without the original binary."
    )


def _replay_decision(entry: dict) -> dict:
    """
    Core replay: load the exact ONNX binary by model_hash, apply the
    stored thresholds from config_snapshot, feed the stored feature_vector,
    and return the replayed decision.
    """
    model_hash: str = entry["model_hash"]
    feature_vector: list = json.loads(entry["feature_vector"])
    config: dict = json.loads(entry["config_snapshot"])

    # Load exact model
    session = _load_model_for_hash(model_hash)

    # Replay inference
    X = np.array(feature_vector, dtype=np.float32).reshape(1, -1)
    out = session.run(["scores"], {"X": X})
    replayed_score: float = float(out[0].flatten()[0])

    # Apply original thresholds from config_snapshot
    anomaly_threshold: float = config["anomaly_threshold"]
    critical_threshold: float = config.get("critical_threshold", -0.5)
    high_threshold: float = config.get("high_threshold", -0.3)
    medium_threshold: float = config.get("medium_threshold", -0.15)

    def classify(score: float) -> str:
        if score < critical_threshold: return "critical"
        if score < high_threshold:    return "high"
        if score < medium_threshold:  return "medium"
        return "low"

    replayed_tier = classify(replayed_score)
    replayed_fraud = replayed_score < anomaly_threshold

    return {
        "decision_id": str(entry["decision_id"]),
        "transaction_id": str(entry["transaction_id"]),
        "model_hash": model_hash,
        "model_version": entry["model_version"],
        "feature_schema_version": entry["feature_schema_ver"],
        "threshold_version": entry["threshold_version"],
        # Original stored decision
        "original": {
            "anomaly_score": entry["anomaly_score"],
            "risk_tier": entry["risk_tier"],
            "is_fraud": entry["is_fraud"],
            "decided_at": str(entry["decided_at"]),
        },
        # Replayed decision
        "replayed": {
            "anomaly_score": round(replayed_score, 6),
            "risk_tier": replayed_tier,
            "is_fraud": replayed_fraud,
        },
        # Comparison
        "match": {
            "score": abs(round(replayed_score, 6) - entry["anomaly_score"]) < 1e-5,
            "tier": replayed_tier == entry["risk_tier"],
            "verdict": replayed_fraud == entry["is_fraud"],
        },
    }


def _print_result(result: dict, as_json: bool) -> bool:
    """Print the replay result. Returns True if all fields match."""
    all_match = all(result["match"].values())

    if as_json:
        result["all_match"] = all_match
        print(json.dumps(result, indent=2, default=str))
        return all_match

    print()
    print(_bold("══ AEGIS Decision Replay ══════════════════════════════════════"))
    print(f"  Decision ID  : {result['decision_id']}")
    print(f"  Transaction  : {result['transaction_id']}")
    print(f"  Model hash   : {result['model_hash'][:24]}…")
    print(f"  Model version: {result['model_version']}")
    print(f"  Schema ver   : {result['feature_schema_version']}")
    print(f"  Thresholds   : {result['threshold_version']}")
    print()
    print(_bold("  ┌─────────────┬─────────────────┬─────────────────┬─────────┐"))
    print(_bold("  │ Field       │ Original        │ Replayed        │ Match?  │"))
    print(_bold("  ├─────────────┼─────────────────┼─────────────────┼─────────┤"))
    o, r, m = result["original"], result["replayed"], result["match"]
    rows = [
        ("score",  o["anomaly_score"],  r["anomaly_score"],  m["score"]),
        ("tier",   o["risk_tier"],      r["risk_tier"],      m["tier"]),
        ("verdict",o["is_fraud"],       r["is_fraud"],       m["verdict"]),
    ]
    for label, orig, rep, matched in rows:
        ok = _green("✓") if matched else _red("✗")
        print(f"  │ {label:<11} │ {str(orig):<15} │ {str(rep):<15} │ {ok}       │")
    print(_bold("  └─────────────┴─────────────────┴─────────────────┴─────────┘"))
    print()

    if all_match:
        print(_green("  ✓ DETERMINISM VERIFIED — replay produces identical decision"))
    else:
        print(_red("  ✗ DIVERGENCE DETECTED — decision is NOT reproducible"))
        print(_yellow("  Possible causes: model binary missing, threshold drift"))
    print()

    return all_match


# ── Main ─────────────────────────────────────────────────────────────────────

async def async_main(args: argparse.Namespace) -> int:
    pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=3)
    try:
        entry = await _fetch_decision(pool, args.decision_id, args.transaction_id)
    finally:
        await pool.close()

    if entry is None:
        print(_red("✗ Decision not found in decision_log."), file=sys.stderr)
        return 2

    try:
        result = _replay_decision(entry)
    except FileNotFoundError as exc:
        print(_red(f"✗ {exc}"), file=sys.stderr)
        return 3

    all_match = _print_result(result, as_json=args.json)

    if args.assert_match and not all_match:
        return 1
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Replay a past AEGIS fraud scoring decision and verify determinism."
    )
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--decision-id",    help="UUID from the decision_log table")
    group.add_argument("--transaction-id", help="Original transaction UUID")
    parser.add_argument(
        "--assert-match",
        action="store_true",
        help="Exit with code 1 if replayed decision differs from original (for CI use)",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Output machine-readable JSON instead of formatted table",
    )
    args = parser.parse_args()
    sys.exit(asyncio.run(async_main(args)))


if __name__ == "__main__":
    main()
