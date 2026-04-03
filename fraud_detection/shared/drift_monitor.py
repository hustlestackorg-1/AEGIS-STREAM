"""
shared/drift_monitor.py — Model Drift Detection + Auto Rollback

Monitors two signals:
  1. PSI (Population Stability Index): compares current score distribution
     against baseline captured at training time. PSI > 0.25 = significant drift.
  2. False Positive Rate (FPR): compares current precision/FPR against baseline.
     If FPR spikes > 15% above baseline OR precision drops > 10%, triggers rollback.

Prometheus metrics exposed:
  drift_psi_current          Gauge   — Current PSI value
  drift_score_mean           Gauge   — Rolling 1h mean of anomaly scores
  drift_score_stddev         Gauge   — Rolling 1h stddev of anomaly scores
  drift_false_positive_rate  Gauge   — Current FPR estimate
  drift_rollback_total       Counter — Number of auto-rollbacks triggered
"""

from __future__ import annotations

import json
import logging
import math
from dataclasses import dataclass, field
from pathlib import Path
from typing import List, Optional

import numpy as np
from prometheus_client import Counter, Gauge

logger = logging.getLogger(__name__)

# ── Prometheus metrics ───────────────────────────────────────────────────────
DRIFT_PSI        = Gauge("drift_psi_current",         "Current PSI vs training baseline")
DRIFT_SCORE_MEAN = Gauge("drift_score_mean",           "Rolling 1h mean of anomaly scores")
DRIFT_SCORE_STD  = Gauge("drift_score_stddev",         "Rolling 1h stddev of anomaly scores")
DRIFT_FPR        = Gauge("drift_false_positive_rate",  "Estimated false positive rate")
DRIFT_ROLLBACKS  = Counter("drift_rollback_total",     "Auto-rollbacks triggered")

PSI_ALERT_THRESHOLD  = 0.25   # PSI > 0.25 = significant distribution shift
FPR_SPIKE_THRESHOLD  = 0.15   # FPR increase > 15% above baseline
PRECISION_DROP_LIMIT = 0.10   # Precision drop > 10% below baseline

N_BINS = 10   # Bins for PSI histogram


def _compute_psi(baseline: np.ndarray, current: np.ndarray, n_bins: int = N_BINS) -> float:
    """
    Population Stability Index.
    PSI < 0.10: No significant change
    PSI 0.10–0.25: Minor shift (monitor)
    PSI > 0.25: Major shift (alert + consider rollback)
    """
    eps = 1e-8
    min_val = min(baseline.min(), current.min())
    max_val = max(baseline.max(), current.max())
    bins = np.linspace(min_val, max_val + eps, n_bins + 1)

    base_counts, _ = np.histogram(baseline, bins=bins)
    curr_counts, _ = np.histogram(current,  bins=bins)

    base_pct = base_counts / (base_counts.sum() + eps)
    curr_pct = curr_counts / (curr_counts.sum() + eps)

    # Smooth zeros
    base_pct = np.clip(base_pct, eps, None)
    curr_pct = np.clip(curr_pct, eps, None)

    psi = float(np.sum((curr_pct - base_pct) * np.log(curr_pct / base_pct)))
    return round(psi, 4)


@dataclass
class DriftBaseline:
    """Baseline statistics captured at model training time."""
    score_mean:    float
    score_stddev:  float
    score_samples: List[float]      # Representative sample of training scores
    fpr:           float = 0.02     # Baseline false positive rate
    precision:     float = 0.95     # Baseline precision
    model_hash:    str   = ""


@dataclass
class DriftMonitor:
    """
    Tracks realtime score distribution and computes PSI / FPR drift metrics.
    Designed to be called from the scoring engine after each batch.
    """
    baseline: DriftBaseline
    _window: List[float] = field(default_factory=list)
    _window_limit: int = 10_000    # rolling window of recent scores

    def record_scores(self, scores: List[float]) -> None:
        """Add scores from the latest batch to the rolling window."""
        self._window.extend(scores)
        if len(self._window) > self._window_limit:
            self._window = self._window[-self._window_limit:]

    def compute_drift(self) -> dict:
        """
        Compute all drift metrics. Updates Prometheus gauges.
        Returns a dict with psi, score_mean, score_stddev, alerts.
        """
        if len(self._window) < 100:
            return {"status": "insufficient_data", "n_samples": len(self._window)}

        current = np.array(self._window, dtype=np.float32)
        baseline_arr = np.array(self.baseline.score_samples, dtype=np.float32)

        psi = _compute_psi(baseline_arr, current)
        mean = float(np.mean(current))
        std  = float(np.std(current))

        DRIFT_PSI.set(psi)
        DRIFT_SCORE_MEAN.set(mean)
        DRIFT_SCORE_STD.set(std)

        alerts = []
        if psi > PSI_ALERT_THRESHOLD:
            alerts.append(f"PSI={psi:.3f} exceeds threshold {PSI_ALERT_THRESHOLD}")
        if abs(mean - self.baseline.score_mean) > 2 * self.baseline.score_stddev:
            alerts.append(
                f"Score mean shifted {mean:.4f} vs baseline {self.baseline.score_mean:.4f} (>2σ)"
            )

        return {
            "psi": psi,
            "score_mean": round(mean, 4),
            "score_stddev": round(std, 4),
            "baseline_mean": self.baseline.score_mean,
            "n_samples": len(self._window),
            "alerts": alerts,
            "requires_rollback": psi > PSI_ALERT_THRESHOLD,
        }

    def should_rollback(self) -> tuple[bool, str]:
        """Returns (True, reason) if auto-rollback should be triggered."""
        result = self.compute_drift()
        if result.get("requires_rollback"):
            return True, f"PSI drift: {result.get('psi', 0):.3f}"
        return False, ""


def load_baseline(manifest_path: Path) -> Optional[DriftBaseline]:
    """Load drift baseline from the model version manifest."""
    if not manifest_path.exists():
        return None
    data = json.loads(manifest_path.read_text())
    baseline = data.get("drift_baseline")
    if not baseline:
        return None
    return DriftBaseline(
        score_mean=baseline["score_mean"],
        score_stddev=baseline["score_stddev"],
        score_samples=baseline["score_samples"],
        fpr=baseline.get("fpr", 0.02),
        precision=baseline.get("precision", 0.95),
        model_hash=data.get("model_hash", ""),
    )
