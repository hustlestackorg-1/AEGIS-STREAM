"""
shared/audit_logger.py — Admin Action Audit Trail

Every admin action (risk-mode change, model reload, replay request) is written
to the admin_audit_log Postgres table. This is append-only — no UPDATE or DELETE.

Used for: regulatory compliance, model risk review, incident post-mortems.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from typing import Any

import asyncpg

logger = logging.getLogger(__name__)

_INSERT_SQL = """
INSERT INTO admin_audit_log (action, actor, payload, outcome, ip_address)
VALUES ($1, $2, $3, $4, $5)
"""


@dataclass
class AuditEvent:
    action: str           # e.g. "risk_mode_change", "model_reload", "replay"
    actor: str            # API key hash prefix or "system"
    payload: dict         # Request body or relevant context
    outcome: str          # "success" | "error"
    ip_address: str = ""  # Client IP from X-Forwarded-For


class AdminAuditLogger:
    """Async append-only audit logger for all admin API actions."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def log(self, event: AuditEvent) -> None:
        """Write one audit event. Failures are logged but never propagate."""
        try:
            async with self._pool.acquire() as conn:
                await conn.execute(
                    _INSERT_SQL,
                    event.action,
                    event.actor,
                    json.dumps(event.payload),
                    event.outcome,
                    event.ip_address,
                )
        except Exception as exc:
            logger.error("AdminAuditLogger write failed (non-fatal): %s", exc)
