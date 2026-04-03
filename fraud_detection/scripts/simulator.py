#!/usr/bin/env python3
"""
Transaction Load Simulator

Simulates 500–1000 TPS of realistic transaction traffic against the
ingestion API using async httpx. Tracks per-request latencies and
prints a summary at the end.

Usage:
    pip install httpx asyncio
    python scripts/simulator.py --tps 750 --duration 60

This is intentionally a standalone script with no framework dependencies
so it can be run against any environment (local, staging, production).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import statistics
import time
import uuid
from datetime import datetime

import httpx

# ── Transaction generators ───────────────────────────────────────────────────

CURRENCIES = ["USD", "EUR", "GBP", "KES", "NGN", "ZAR"]
CHANNELS = ["web", "mobile", "atm", "pos"]
COUNTRIES = ["US", "GB", "KE", "NG", "ZA", "DE", "FR", "AU"]
TX_TYPES = ["purchase", "transfer", "withdrawal", "deposit"]


def _generate_transaction(user_pool: list[str]) -> dict:
    """Generate a random realistic transaction payload."""
    user_id = random.choice(user_pool)
    merchant_country = random.choice(COUNTRIES)
    user_country = random.choice(COUNTRIES)

    # Inject 3% high-value anomalous transactions
    if random.random() < 0.03:
        amount = round(random.uniform(50_000, 250_000), 2)
    else:
        amount = round(random.uniform(1, 5000), 2)

    return {
        "transaction_id": str(uuid.uuid4()),
        "user_id": user_id,
        "merchant_id": f"merch-{random.randint(1, 200):04d}",
        "amount": amount,
        "currency": random.choice(CURRENCIES),
        "transaction_type": random.choice(TX_TYPES),
        "channel": random.choice(CHANNELS),
        "merchant_country": merchant_country,
        "user_country": user_country,
        "timestamp": datetime.utcnow().isoformat() + "Z",
    }


# ── Async worker ─────────────────────────────────────────────────────────────

async def _send_transaction(
    client: httpx.AsyncClient,
    url: str,
    payload: dict,
    results: list,
) -> None:
    t0 = time.perf_counter()
    try:
        response = await client.post(url, json=payload, timeout=5.0)
        latency_ms = (time.perf_counter() - t0) * 1000
        results.append(
            {
                "status": response.status_code,
                "latency_ms": latency_ms,
                "ok": response.status_code == 202,
            }
        )
    except httpx.TimeoutException:
        results.append({"status": 0, "latency_ms": 5000, "ok": False, "error": "timeout"})
    except Exception as exc:
        results.append({"status": 0, "latency_ms": 0, "ok": False, "error": str(exc)})


async def run_simulation(
    target_url: str,
    tps: int,
    duration_seconds: int,
) -> None:
    """
    Run the load simulation for the specified duration.

    Maintains target TPS using a token-bucket-like approach: each second,
    dispatch exactly `tps` concurrent requests with asyncio.gather.
    """
    user_pool = [f"user-{i:06d}" for i in range(1, 5001)]  # 5,000 synthetic users
    results: list[dict] = []
    total_sent = 0

    print(f"\n🚀 Starting load simulation:")
    print(f"   Target: {target_url}")
    print(f"   TPS: {tps} | Duration: {duration_seconds}s")
    print(f"   Expected total: {tps * duration_seconds:,} transactions\n")

    async with httpx.AsyncClient(
        limits=httpx.Limits(max_connections=500, max_keepalive_connections=100),
        http2=False,
    ) as client:
        start = time.perf_counter()
        for second in range(duration_seconds):
            second_start = time.perf_counter()
            batch = [_generate_transaction(user_pool) for _ in range(tps)]
            tasks = [
                _send_transaction(client, target_url, tx, results) for tx in batch
            ]
            await asyncio.gather(*tasks)
            total_sent += tps

            elapsed = time.perf_counter() - second_start
            remaining = 1.0 - elapsed
            if remaining > 0:
                await asyncio.sleep(remaining)

            # Progress every 5 seconds
            if (second + 1) % 5 == 0:
                success_rate = sum(1 for r in results if r["ok"]) / len(results) * 100
                recent_latencies = [r["latency_ms"] for r in results[-tps:]]
                p99 = statistics.quantiles(recent_latencies, n=100)[98] if len(recent_latencies) >= 100 else 0
                print(
                    f"   s={second+1:3d} | sent={total_sent:,} | "
                    f"success={success_rate:.1f}% | recent_p99={p99:.1f}ms"
                )

    total_elapsed = time.perf_counter() - start
    _print_summary(results, total_elapsed, tps)


def _print_summary(results: list[dict], duration: float, target_tps: int) -> None:
    """Print a latency summary table."""
    latencies = [r["latency_ms"] for r in results]
    successes = sum(1 for r in results if r["ok"])
    errors = len(results) - successes

    qs = statistics.quantiles(latencies, n=100)
    actual_tps = len(results) / duration

    print("\n" + "═" * 55)
    print("  LOAD SIMULATION RESULTS")
    print("═" * 55)
    print(f"  Total requests : {len(results):,}")
    print(f"  Successes      : {successes:,} ({successes/len(results)*100:.1f}%)")
    print(f"  Errors         : {errors:,}")
    print(f"  Duration       : {duration:.1f}s")
    print(f"  Actual TPS     : {actual_tps:.0f} (target: {target_tps})")
    print(f"──────────────────────────────────────────────────────")
    print(f"  Latency (ms):")
    print(f"    p50  : {qs[49]:.1f}")
    print(f"    p75  : {qs[74]:.1f}")
    print(f"    p90  : {qs[89]:.1f}")
    print(f"    p95  : {qs[94]:.1f}")
    print(f"    p99  : {qs[98]:.1f}   {'✅ SLA OK' if qs[98] < 150 else '❌ SLA BREACH'}")
    print(f"    p999 : {qs[98]:.1f}")
    print(f"    max  : {max(latencies):.1f}")
    print("═" * 55)


# ── Entrypoint ───────────────────────────────────────────────────────────────

def main() -> None:
    parser = argparse.ArgumentParser(description="Fraud detection load simulator")
    parser.add_argument(
        "--url",
        default="http://localhost:8000/transactions",
        help="Ingestion API URL",
    )
    parser.add_argument("--tps", type=int, default=750, help="Target transactions per second")
    parser.add_argument("--duration", type=int, default=30, help="Simulation duration in seconds")
    args = parser.parse_args()

    asyncio.run(run_simulation(args.url, args.tps, args.duration))


if __name__ == "__main__":
    main()
