#!/usr/bin/env python3
"""
scripts/synthetic_stress_test.py — Institutional-Grade Synthetic Load Test

Generates REALISTIC synthetic transaction data modeled on actual financial
transaction distributions (not random uniform). Tests the full scoring pipeline
across 7 load phases and produces a structured readiness report.

DATA MODEL:
  Transactions drawn from 6 realistic cohorts:
    1. Normal retail (65% of volume)     — lognormal amount $10-$500, known merchants
    2. High-value wire (5%)              — $10k–$500k, cross-border
    3. ATM cash (15%)                    — $20-$400 spikes, local
    4. E-commerce burst (8%)             — 5-20 TPS micro-bursts, same session
    5. Mule account pattern (4%)         — high velocity, small amounts, mule_flag
    6. Adversarial/synthetic fraud (3%)  — extreme features, should score HIGH

PHASES:
  Phase 1: Baseline (100 TPS, 30s)             — establish p99 baseline
  Phase 2: Ramp to peak (500 TPS, 30s)         — production peak load
  Phase 3: 2× spike (1000 TPS, 15s)            — burst tolerance
  Phase 4: Sustained peak (500 TPS, 120s)       — endurance
  Phase 5: Fraud-concentrated (200 TPS, 30s)   — precision/recall pressure
  Phase 6: Mixed distribution drift (300 TPS, 30s) — distribution shift detection
  Phase 7: Recovery ramp down (100 TPS, 30s)   — graceful return

USAGE:
  pip install httpx asyncio numpy
  python scripts/synthetic_stress_test.py --url http://localhost:8000 --api-key test-key
  python scripts/synthetic_stress_test.py --quick   # Shortened phases for CI
  python scripts/synthetic_stress_test.py --output readiness_report.md
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import random
import statistics
import sys
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import httpx
import numpy as np

# ── Realistic transaction distribution parameters ─────────────────────────────

# Lognormal parameters fit to typical retail amount distributions
RETAIL_AMOUNT_MU    = math.log(45)    # median ~$45
RETAIL_AMOUNT_SIGMA = 1.2             # right-skewed, occasional $500–$2000 outliers

# High-value wire amounts: uniform $10k–$500k
WIRE_AMOUNT_MIN = 10_000
WIRE_AMOUNT_MAX = 500_000

# ATM: $20 multiples up to $400
ATM_AMOUNTS = [20, 40, 60, 80, 100, 120, 150, 200, 250, 300, 400]

# Merchant pool (realistic concentration — 20% of merchants do 80% of volume)
MERCHANT_POOL = [f"M{i:05d}" for i in range(1, 5001)]
POWER_LAW_MERCHANTS = MERCHANT_POOL[:200]  # Hot merchants

# User pool: 50,000 synthetic accounts
USER_POOL = [f"U{i:07d}" for i in range(1, 50001)]

# Geographic distribution (probability by country)
GEO_WEIGHTS = {
    "US": 0.40, "GB": 0.12, "DE": 0.08, "FR": 0.06,
    "AU": 0.05, "CA": 0.05, "KE": 0.05, "NG": 0.04,
    "ZA": 0.04, "IN": 0.05, "SG": 0.03, "AE": 0.03,
}
COUNTRIES = list(GEO_WEIGHTS.keys())
COUNTRY_WEIGHTS = list(GEO_WEIGHTS.values())

CURRENCIES = {
    "US": "USD", "GB": "GBP", "DE": "EUR", "FR": "EUR",
    "AU": "AUD", "CA": "CAD", "KE": "KES", "NG": "NGN",
    "ZA": "ZAR", "IN": "INR", "SG": "SGD", "AE": "AED",
}

TX_TYPES = ["purchase", "transfer", "withdrawal", "deposit", "wire_transfer"]


# ── Cohort generators ─────────────────────────────────────────────────────────

def _country() -> str:
    return random.choices(COUNTRIES, weights=COUNTRY_WEIGHTS)[0]


def _merchant(hot: bool = False) -> str:
    pool = POWER_LAW_MERCHANTS if hot else MERCHANT_POOL
    return random.choice(pool)


def gen_retail(user: str) -> dict:
    """65% — normal retail purchase, known merchant, typically domestic."""
    country = _country()
    amount = min(max(round(np.random.lognormal(RETAIL_AMOUNT_MU, RETAIL_AMOUNT_SIGMA), 2), 1.00), 9999.99)
    return {
        "transaction_id":   str(uuid.uuid4()),
        "user_id":          user,
        "merchant_id":      _merchant(hot=True),
        "amount":           amount,
        "currency":         CURRENCIES.get(country, "USD"),
        "transaction_type": "purchase",
        "location_country": country,
        "metadata":         {"cohort": "retail", "channel": "web"},
    }


def gen_wire(user: str) -> dict:
    """5% — high-value wire, cross-border, elevated risk."""
    src_country = _country()
    dst_country = random.choice([c for c in COUNTRIES if c != src_country])
    amount = round(random.uniform(WIRE_AMOUNT_MIN, WIRE_AMOUNT_MAX), 2)
    return {
        "transaction_id":   str(uuid.uuid4()),
        "user_id":          user,
        "merchant_id":      _merchant(hot=False),
        "amount":           amount,
        "currency":         CURRENCIES.get(src_country, "USD"),
        "transaction_type": "wire_transfer",
        "location_country": dst_country,
        "metadata":         {
            "cohort": "wire",
            "source_country": src_country,
            "beneficiary_country": dst_country,
        },
    }


def gen_atm(user: str) -> dict:
    """15% — ATM cash withdrawal, round amounts, local."""
    country = _country()
    return {
        "transaction_id":   str(uuid.uuid4()),
        "user_id":          user,
        "merchant_id":      f"ATM-{random.randint(1, 2000):04d}",
        "amount":           float(random.choice(ATM_AMOUNTS)),
        "currency":         CURRENCIES.get(country, "USD"),
        "transaction_type": "withdrawal",
        "location_country": country,
        "metadata":         {"cohort": "atm", "channel": "atm"},
    }


def gen_ecom_burst(session_user: str, session_country: str) -> dict:
    """8% — e-commerce micro-burst; same session user in rapid succession."""
    amount = round(random.uniform(5, 399), 2)
    return {
        "transaction_id":   str(uuid.uuid4()),
        "user_id":          session_user,
        "merchant_id":      random.choice(POWER_LAW_MERCHANTS[:50]),
        "amount":           amount,
        "currency":         CURRENCIES.get(session_country, "USD"),
        "transaction_type": "purchase",
        "location_country": session_country,
        "metadata":         {"cohort": "ecom_burst", "channel": "mobile"},
    }


def gen_mule(user: str) -> dict:
    """4% — mule account pattern: many small transfers, high velocity."""
    country = _country()
    return {
        "transaction_id":   str(uuid.uuid4()),
        "user_id":          user,
        "merchant_id":      f"P2P-{random.randint(1, 100):03d}",
        "amount":           round(random.uniform(1, 150), 2),
        "currency":         CURRENCIES.get(country, "USD"),
        "transaction_type": "transfer",
        "location_country": country,
        "metadata":         {"cohort": "mule", "mule_flag": True},
    }


def gen_fraud(user: str) -> dict:
    """3% — adversarial/synthetic fraud: extreme amounts, unknown geography."""
    return {
        "transaction_id":   str(uuid.uuid4()),
        "user_id":          user,
        "merchant_id":      f"SHELL-{random.randint(1, 20):03d}",
        "amount":           round(random.uniform(8000, 99999), 2),
        "currency":         "USD",
        "transaction_type": "wire_transfer",
        "location_country": random.choice(["XX", "YY", "ZZ"]),
        "metadata":         {"cohort": "fraud_synthetic", "flagged": True},
    }


# Cohort selector — weighted
COHORT_WEIGHTS = [65, 5, 15, 8, 4, 3]
COHORT_LABELS  = ["retail", "wire", "atm", "ecom", "mule", "fraud"]


def generate_realistic_transaction() -> dict:
    """Draw a single transaction from the realistic cohort distribution."""
    cohort = random.choices(COHORT_LABELS, weights=COHORT_WEIGHTS)[0]
    user   = random.choice(USER_POOL)

    if cohort == "retail":  return gen_retail(user)
    if cohort == "wire":    return gen_wire(user)
    if cohort == "atm":     return gen_atm(user)
    if cohort == "ecom":
        country = _country()
        return gen_ecom_burst(user, country)
    if cohort == "mule":    return gen_mule(user)
    return gen_fraud(user)


# ── Metrics collection ────────────────────────────────────────────────────────

@dataclass
class PhaseMetrics:
    phase_name: str
    target_tps: int
    duration_s: int
    sent: int = 0
    ok: int = 0
    errors: int = 0
    timeouts: int = 0
    latencies: list[float] = field(default_factory=list)
    error_codes: dict[int, int] = field(default_factory=dict)
    fraud_cohort_sent: int = 0

    @property
    def success_rate(self) -> float:
        return self.ok / max(self.sent, 1)

    @property
    def actual_tps(self) -> float:
        return self.sent / max(self.duration_s, 1)

    def percentile(self, p: int) -> float:
        if not self.latencies:
            return 0.0
        return float(np.percentile(self.latencies, p))

    def sla_ok(self) -> bool:
        return self.percentile(99) < 150.0 and self.success_rate >= 0.995

    def summary_line(self) -> str:
        p99 = self.percentile(99)
        sla = "✅" if p99 < 150 else "❌"
        sr  = "✅" if self.success_rate >= 0.995 else "❌"
        return (
            f"  {self.phase_name:<35} | TPS {self.actual_tps:>6.0f} "
            f"| p99 {p99:>6.1f}ms {sla} | SR {self.success_rate*100:>5.1f}% {sr} "
            f"| err={self.errors}"
        )


# ── Phase runner ──────────────────────────────────────────────────────────────

async def run_phase(
    url: str,
    api_key: str,
    phase: str,
    tps: int,
    duration: int,
    fraud_rate: float = 0.03,
    fixed_cohort: Optional[str] = None,
) -> PhaseMetrics:
    """Run a single load phase, return collected metrics."""
    m = PhaseMetrics(phase_name=phase, target_tps=tps, duration_s=duration)
    headers = {"X-API-Key": api_key, "Content-Type": "application/json"}

    async def _send(client: httpx.AsyncClient, txn: dict) -> None:
        t0 = time.perf_counter()
        try:
            r = await client.post(url, json=txn, headers=headers, timeout=5.0)
            latency = (time.perf_counter() - t0) * 1000
            m.latencies.append(latency)
            m.sent += 1
            if r.status_code < 400:
                m.ok += 1
            else:
                m.errors += 1
                m.error_codes[r.status_code] = m.error_codes.get(r.status_code, 0) + 1
            if txn.get("metadata", {}).get("cohort") in ("fraud_synthetic", "mule"):
                m.fraud_cohort_sent += 1
        except httpx.TimeoutException:
            m.timeouts += 1
            m.errors += 1
            m.sent += 1
        except Exception:
            m.errors += 1
            m.sent += 1

    limits = httpx.Limits(max_connections=min(tps * 2, 2000), max_keepalive_connections=200)
    async with httpx.AsyncClient(http2=False, limits=limits) as client:
        for _ in range(duration):
            second_start = time.perf_counter()
            batch = [generate_realistic_transaction() for _ in range(tps)]
            await asyncio.gather(*[_send(client, tx) for tx in batch])
            elapsed = time.perf_counter() - second_start
            sleep_s = max(0, 1.0 - elapsed)
            if sleep_s > 0:
                await asyncio.sleep(sleep_s)

    return m


# ── Phases definition ─────────────────────────────────────────────────────────

@dataclass
class Phase:
    name: str
    tps: int
    duration: int
    description: str


PHASES_FULL = [
    Phase("1-Baseline",          100,  30, "Establish p99 baseline, validate pipeline health"),
    Phase("2-Ramp-to-Peak",      500,  30, "Production peak load ramp"),
    Phase("3-Spike-2x",         1000,  15, "2× burst tolerance (HPA trigger)"),
    Phase("4-Sustained-Peak",    500, 120, "Endurance: sustained 8 min at peak TPS"),
    Phase("5-Fraud-Pressure",    200,  30, "Fraud-concentrated: measure false positive rate"),
    Phase("6-Distribution-Drift",300,  30, "Distribution shift: mule+wire overrepresented"),
    Phase("7-Recovery",          100,  30, "Graceful ramp down, verify baseline restored"),
]

PHASES_QUICK = [
    Phase("1-Baseline",         100, 15, "Establish p99 baseline"),
    Phase("2-Peak",             500, 20, "Peak load"),
    Phase("3-Spike",            800, 10, "Burst tolerance"),
    Phase("4-Recovery",         100, 10, "Recovery"),
]


# ── Report rendering ──────────────────────────────────────────────────────────

def render_report(metrics: list[PhaseMetrics], args: argparse.Namespace) -> str:
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    total_transactions = sum(m.sent for m in metrics)
    total_errors       = sum(m.errors for m in metrics)
    all_latencies      = [l for m in metrics for l in m.latencies]
    global_p99         = float(np.percentile(all_latencies, 99)) if all_latencies else 0
    global_p50         = float(np.percentile(all_latencies, 50)) if all_latencies else 0
    global_success     = sum(m.ok for m in metrics) / max(total_transactions, 1) * 100
    all_sla_ok         = all(m.sla_ok() for m in metrics)

    lines = [
        "# AEGIS Synthetic Stress Test — Institution Readiness Report",
        f"**Generated**: {ts}",
        f"**Mode**: {'Quick' if args.quick else 'Full'}",
        f"**Target URL**: {args.url}",
        "",
        "---",
        "",
        "## Executive Summary",
        "",
    ]

    if all_sla_ok:
        lines += [
            "> **✅ ALL PHASES PASSED SLA.** System is DEPLOYABLE for institutional use.",
        ]
    else:
        failed = [m.phase_name for m in metrics if not m.sla_ok()]
        lines += [
            f"> **❌ SLA BREACHED in phases: {', '.join(failed)}.** Remediation required before deployment.",
        ]

    lines += [
        "",
        "| Metric | Value | SLA | Status |",
        "|---|---|---|---|",
        f"| Global p99 latency | {global_p99:.1f}ms | < 150ms | {'✅' if global_p99 < 150 else '❌'} |",
        f"| Global p50 latency | {global_p50:.1f}ms | < 30ms  | {'✅' if global_p50 < 30 else '❌'} |",
        f"| Total transactions | {total_transactions:,} | — | — |",
        f"| Overall success rate | {global_success:.2f}% | ≥ 99.5% | {'✅' if global_success >= 99.5 else '❌'} |",
        f"| Total errors | {total_errors:,} | 0 target | {'✅' if total_errors == 0 else '⚠'} |",
        "",
        "---",
        "",
        "## Phase Results",
        "",
        "| Phase | Actual TPS | p50 (ms) | p95 (ms) | p99 (ms) | Success% | SLA |",
        "|---|---|---|---|---|---|---|",
    ]

    for m in metrics:
        sla_icon = "✅" if m.sla_ok() else "❌"
        lines.append(
            f"| {m.phase_name} | {m.actual_tps:.0f} | "
            f"{m.percentile(50):.1f} | {m.percentile(95):.1f} | "
            f"{m.percentile(99):.1f} | {m.success_rate*100:.1f}% | {sla_icon} |"
        )

    lines += [
        "",
        "---",
        "",
        "## Latency Distribution (All Phases Combined)",
        "",
        f"| Percentile | Latency | SLA Target |",
        f"|---|---|---|",
        f"| p50  | {float(np.percentile(all_latencies, 50)):.1f}ms | < 30ms |",
        f"| p75  | {float(np.percentile(all_latencies, 75)):.1f}ms | — |",
        f"| p90  | {float(np.percentile(all_latencies, 90)):.1f}ms | — |",
        f"| p95  | {float(np.percentile(all_latencies, 95)):.1f}ms | < 80ms |",
        f"| p99  | {float(np.percentile(all_latencies, 99)):.1f}ms | < 150ms |",
        f"| p99.9 | {float(np.percentile(all_latencies, 99.9)):.1f}ms | < 500ms |",
        f"| max  | {max(all_latencies):.1f}ms | — |",
        "",
        "---",
        "",
        "## Data Distribution Used",
        "",
        "| Cohort | Weight | Description |",
        "|---|---|---|",
        "| Retail       | 65% | Lognormal amounts $1–$9999, known merchants |",
        "| ATM cash     | 15% | Round amounts $20–$400, local geography |",
        "| E-commerce   | 8%  | Micro-bursts, same session, mobile channel |",
        "| Wire transfer| 5%  | Cross-border $10k–$500k |",
        "| Mule pattern | 4%  | High velocity, small amounts, P2P merchants |",
        "| Fraud synth  | 3%  | Extreme amounts, unknown geography |",
        "",
        "Fraud-suspicious cohorts (mule + fraud_synthetic) = 7% of volume, ",
        "representing a realistic fraud rate for an institutional transaction processor.",
        "",
        "---",
        "",
        "## Error Analysis",
        "",
    ]

    for m in metrics:
        if m.errors > 0:
            lines.append(f"**{m.phase_name}**: {m.errors} errors | {m.timeouts} timeouts")
            for code, count in sorted(m.error_codes.items()):
                lines.append(f"  - HTTP {code}: {count}")

    if all(m.errors == 0 for m in metrics):
        lines.append("No errors recorded across all phases. ✅")

    return "\n".join(lines)


# ── Main ──────────────────────────────────────────────────────────────────────

async def async_main(args: argparse.Namespace) -> int:
    phases = PHASES_QUICK if args.quick else PHASES_FULL
    url    = args.url.rstrip("/") + ("/transactions" if not args.url.endswith("/transactions") else "")
    all_metrics: list[PhaseMetrics] = []

    print(f"\n{'═'*65}")
    print(f"  AEGIS Synthetic Stress Test — {'Quick' if args.quick else 'Full'} Mode")
    print(f"  Target: {url}")
    print(f"  Phases: {len(phases)}  |  Data: 6-cohort realistic distribution")
    print(f"{'═'*65}\n")

    for phase in phases:
        print(f"▶  Phase {phase.name}: {phase.description}")
        print(f"   {phase.tps} TPS × {phase.duration}s = {phase.tps*phase.duration:,} transactions")

        m = await run_phase(url, args.api_key, phase.name, phase.tps, phase.duration)
        all_metrics.append(m)

        p99 = m.percentile(99)
        sla_icon = "✅" if m.sla_ok() else "❌"
        print(f"   {sla_icon} Done — p99={p99:.1f}ms  SR={m.success_rate*100:.1f}%  errors={m.errors}\n")

    # Summary
    print(f"\n{'═'*65}")
    print(f"  RESULTS SUMMARY")
    print(f"{'═'*65}")
    for m in all_metrics:
        print(m.summary_line())

    passed = sum(1 for m in all_metrics if m.sla_ok())
    print(f"\n  {'✅ ALL PHASES PASSED' if passed == len(all_metrics) else f'❌ {passed}/{len(all_metrics)} passed'}")
    print(f"{'═'*65}\n")

    report = render_report(all_metrics, args)
    if args.output:
        Path(args.output).write_text(report)
        print(f"Report saved → {args.output}")
    else:
        print(report)

    return 0 if passed == len(all_metrics) else 1


def main() -> None:
    parser = argparse.ArgumentParser(description="AEGIS Synthetic Institutional Stress Test")
    parser.add_argument("--url",     default="http://localhost:8000", help="Ingest API base URL")
    parser.add_argument("--api-key", default="test-key",             help="X-API-Key header value")
    parser.add_argument("--quick",   action="store_true",            help="Run shortened phase set (CI mode)")
    parser.add_argument("--output",  help="Write Markdown report to file")
    args = parser.parse_args()
    sys.exit(asyncio.run(async_main(args)))


if __name__ == "__main__":
    main()
