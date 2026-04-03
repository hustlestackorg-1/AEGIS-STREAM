"""
shared/risk_config.py — Live Risk Mode Configuration

A Redis-backed hot-reloadable config object that controls the scoring engine's
operational mode without a pod restart. Updated via POST /admin/risk-mode.

Redis key: aegis:risk_config (JSON hash, TTL-less — persists until changed)

Flags:
  fail_open                bool   — On degradation, allow all through (True) vs block (False)
  degrade_to_rules_only    bool   — Skip ONNX, evaluate hard velocity rules only
  emergency_threshold_shift float  — ± % shift on ANOMALY_THRESHOLD at runtime (e.g. +20 = stricter)
  manual_override_mode     bool   — Force ALL transactions to HIGH tier for manual review
"""

from __future__ import annotations

import asyncio
import json
import logging
from typing import Optional

from pydantic import BaseModel, Field

logger = logging.getLogger(__name__)

REDIS_KEY = "aegis:risk_config"
RELOAD_INTERVAL_SECS = 5.0   # hot-reload poll frequency


class RiskModeConfig(BaseModel):
    """
    Live risk mode flags. All fields have safe production defaults.
    Stored as JSON in Redis; hot-reloaded every RELOAD_INTERVAL_SECS.
    """
    fail_open: bool = Field(
        True,
        description="If True, allow transactions through when Redis/Postgres degrades (fail-open). "
                    "If False, hard-block and return 503.",
    )
    degrade_to_rules_only: bool = Field(
        False,
        description="Skip ONNX inference entirely; score using hard velocity rules only. "
                    "Use during model incidents or ORT failures.",
    )
    emergency_threshold_shift: float = Field(
        0.0,
        ge=-50.0,
        le=50.0,
        description="Emergency shift (%) applied to ANOMALY_THRESHOLD. "
                    "+20 = 20% stricter (catch more fraud). -20 = 20% looser (fewer false positives).",
    )
    manual_override_mode: bool = Field(
        False,
        description="If True, ALL transactions are routed to HIGH tier for manual investigator review. "
                    "Use during known fraud spikes or security incidents.",
    )

    def effective_threshold(self, base_threshold: float) -> float:
        """Apply emergency_threshold_shift to the base ANOMALY_THRESHOLD."""
        if self.emergency_threshold_shift == 0.0:
            return base_threshold
        shift = base_threshold * (self.emergency_threshold_shift / 100.0)
        return base_threshold - shift   # subtract: more negative = stricter

    class Config:
        extra = "ignore"


# Module-level singleton — updated by the hot-reload loop
_current_config: RiskModeConfig = RiskModeConfig()


def get_risk_config() -> RiskModeConfig:
    """Thread-safe read of the current risk config. Always returns a valid object."""
    return _current_config


class RiskConfigLoader:
    """
    Background hot-reload loop.
    Call start() once at service startup; it runs until the event loop exits.
    """

    def __init__(self, redis_client) -> None:
        self._redis = redis_client
        self._task: Optional[asyncio.Task] = None

    async def start(self) -> None:
        """Launch the background poll loop as an asyncio task."""
        self._task = asyncio.create_task(self._loop(), name="risk-config-loader")
        logger.info("RiskConfigLoader started (interval=%.1fs)", RELOAD_INTERVAL_SECS)

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()

    async def _loop(self) -> None:
        global _current_config
        while True:
            try:
                raw = await self._redis.get(REDIS_KEY)
                if raw:
                    data = json.loads(raw)
                    _current_config = RiskModeConfig(**data)
            except Exception as exc:
                logger.warning("RiskConfigLoader: failed to reload config: %s", exc)
            await asyncio.sleep(RELOAD_INTERVAL_SECS)

    @staticmethod
    async def write(redis_client, config: RiskModeConfig) -> None:
        """Persist a new RiskModeConfig to Redis (used by the admin API)."""
        await redis_client.set(REDIS_KEY, config.model_dump_json())
        global _current_config
        _current_config = config
        logger.info(
            "RiskModeConfig updated: fail_open=%s degrade=%s shift=%.1f override=%s",
            config.fail_open,
            config.degrade_to_rules_only,
            config.emergency_threshold_shift,
            config.manual_override_mode,
        )
