"""
scripts/drift_check.py — Scheduled Drift Check + Auto Rollback

Runs every 15 minutes (via cron or Airflow). Queries Postgres for recent
score distributions, computes PSI against the stored baseline, and triggers
an automatic rollback to the previous model version if thresholds are breached.

Usage:
  python scripts/drift_check.py                     # Check and rollback if needed
  python scripts/drift_check.py --dry-run           # Check only, no rollback
  python scripts/drift_check.py --window-hours 1    # Control lookback window
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import asyncpg
import httpx
import numpy as np

DATABASE_URL    = os.getenv("DATABASE_URL", "postgresql://fraud:fraud@localhost:5432/fraud_detection")
ADMIN_API_URL   = os.getenv("SCORING_ADMIN_URL", "http://localhost:8080")
ADMIN_SECRET    = os.getenv("SCORING_ADMIN_SECRET", "")
MODELS_DIR      = Path(os.getenv("MODELS_DIR", "./models"))
MANIFEST_PATH   = MODELS_DIR / "active_version.json"
HISTORY_PATH    = MODELS_DIR / "version_history.json"

PSI_ROLLBACK_THRESHOLD  = 0.25
FPR_ROLLBACK_THRESHOLD  = 0.15


def _green(s: str) -> str: return f"\033[92m{s}\033[0m"
def _red(s:   str) -> str: return f"\033[91m{s}\033[0m"
def _yellow(s: str) -> str: return f"\033[93m{s}\033[0m"


def _compute_psi(baseline: np.ndarray, current: np.ndarray, n_bins: int = 10) -> float:
    eps = 1e-8
    min_v = min(baseline.min(), current.min())
    max_v = max(baseline.max(), current.max()) + eps
    bins = np.linspace(min_v, max_v, n_bins + 1)
    b, _ = np.histogram(baseline, bins=bins)
    c, _ = np.histogram(current, bins=bins)
    bp = np.clip(b / (b.sum() + eps), eps, None)
    cp = np.clip(c / (c.sum() + eps), eps, None)
    return float(round(np.sum((cp - bp) * np.log(cp / bp)), 4))


async def _fetch_recent_scores(pool: asyncpg.Pool, window_hours: int) -> np.ndarray:
    since = datetime.now(timezone.utc) - timedelta(hours=window_hours)
    rows = await pool.fetch(
        "SELECT anomaly_score FROM scored_transactions WHERE scored_at >= $1", since
    )
    return np.array([r["anomaly_score"] for r in rows], dtype=np.float32)


def _load_baseline() -> dict | None:
    if not MANIFEST_PATH.exists():
        return None
    data = json.loads(MANIFEST_PATH.read_text())
    return data.get("drift_baseline")


def _load_previous_version() -> str | None:
    """Return the ONNX path of the previous model version from history."""
    if not HISTORY_PATH.exists():
        return None
    history = json.loads(HISTORY_PATH.read_text())
    versions = history.get("versions", [])
    if len(versions) < 2:
        return None
    return versions[-2].get("onnx_path")   # Second-to-last version


async def _trigger_rollback(dry_run: bool, reason: str) -> bool:
    """Hot-reload the previous model version via the admin API."""
    prev_path = _load_previous_version()
    if not prev_path:
        print(_red("✗ Cannot rollback: no previous version in history"))
        return False

    if dry_run:
        print(_yellow(f"[DRY RUN] Would rollback to {prev_path} — reason: {reason}"))
        return True

    # Write previous path as active in manifest temporarily for reload
    manifest = json.loads(MANIFEST_PATH.read_text())
    prev_manifest = {**manifest, "onnx_path": prev_path, "active_version": "rollback"}
    MANIFEST_PATH.write_text(json.dumps(prev_manifest, indent=2))

    async with httpx.AsyncClient(timeout=15.0) as client:
        resp = await client.post(
            f"{ADMIN_API_URL}/admin/reload-model",
            headers={"X-Admin-Secret": ADMIN_SECRET},
        )
        if resp.status_code == 200:
            print(_green(f"✓ Rollback successful — {reason}"))
            return True
        else:
            print(_red(f"✗ Rollback API call failed: {resp.status_code} {resp.text}"))
            return False


async def async_main(args: argparse.Namespace) -> int:
    baseline = _load_baseline()
    if not baseline:
        print(_yellow("⚠ No drift baseline found in manifest — skipping check"))
        return 0

    pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=3)
    try:
        current_scores = await _fetch_recent_scores(pool, args.window_hours)
    finally:
        await pool.close()

    if len(current_scores) < 50:
        print(_yellow(f"⚠ Only {len(current_scores)} scores in window — insufficient for PSI check"))
        return 0

    baseline_scores = np.array(baseline["score_samples"], dtype=np.float32)
    psi = _compute_psi(baseline_scores, current_scores)
    mean_now = float(np.mean(current_scores))
    std_now  = float(np.std(current_scores))

    print(f"\n{'═'*55}")
    print(f"  AEGIS Drift Check — {datetime.now().strftime('%Y-%m-%d %H:%M UTC')}")
    print(f"  Window: {args.window_hours}h  |  Samples: {len(current_scores)}")
    print(f"{'═'*55}")
    print(f"  PSI:          {psi:.4f}  (threshold: {PSI_ROLLBACK_THRESHOLD})")
    print(f"  Score mean:   {mean_now:.4f}  (baseline: {baseline['score_mean']:.4f})")
    print(f"  Score stddev: {std_now:.4f}  (baseline: {baseline['score_stddev']:.4f})")

    rollback_needed = psi > PSI_ROLLBACK_THRESHOLD
    rollback_reason = ""

    if rollback_needed:
        rollback_reason = f"PSI={psi:.4f} exceeds threshold {PSI_ROLLBACK_THRESHOLD}"
        print(_red(f"\n  ✗ DRIFT DETECTED: {rollback_reason}"))
        ok = await _trigger_rollback(args.dry_run, rollback_reason)
        return 0 if ok else 1
    else:
        print(_green(f"\n  ✓ No significant drift (PSI={psi:.4f})"))
        return 0


def main() -> None:
    parser = argparse.ArgumentParser(description="AEGIS drift check + auto-rollback")
    parser.add_argument("--dry-run", action="store_true", help="Check without triggering rollback")
    parser.add_argument("--window-hours", type=int, default=1, help="Lookback window in hours")
    args = parser.parse_args()
    sys.exit(asyncio.run(async_main(args)))


if __name__ == "__main__":
    main()
