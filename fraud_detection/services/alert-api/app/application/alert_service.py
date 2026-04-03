"""
Alert API — Application Layer

Query service for retrieving, filtering, and paginating stored fraud alerts.
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import List, Optional, Protocol

from shared.models import FraudAlert, RiskTier

logger = logging.getLogger(__name__)


class AlertRepository(Protocol):
    """Port: persistence backend for FraudAlert records."""

    async def fetch_alerts(
        self,
        *,
        risk_tier: Optional[RiskTier],
        user_id: Optional[str],
        since: Optional[datetime],
        limit: int,
        offset: int,
    ) -> List[FraudAlert]:
        ...

    async def count_alerts(
        self,
        *,
        risk_tier: Optional[RiskTier],
        user_id: Optional[str],
        since: Optional[datetime],
    ) -> int:
        ...


class AlertQueryService:
    """
    Application service for querying fraud alerts.

    Wraps the AlertRepository port with pagination, filtering, and
    structured logging. Keeps FastAPI handler logic thin.
    """

    def __init__(self, repository: AlertRepository) -> None:
        self._repo = repository

    async def list_alerts(
        self,
        *,
        risk_tier: Optional[RiskTier] = None,
        user_id: Optional[str] = None,
        since: Optional[datetime] = None,
        limit: int = 50,
        offset: int = 0,
    ) -> dict:
        """
        Return a paginated list of fraud alerts matching the given filters.

        Args:
            risk_tier: Filter to a specific risk tier. None returns all tiers.
            user_id: Filter to a specific user. None returns all users.
            since: Return only alerts alerted_at >= this datetime.
            limit: Maximum records per page (capped at 500 server-side).
            offset: Pagination offset.

        Returns:
            Dict with 'items' (list of FraudAlert), 'total', 'limit', 'offset'.
        """
        limit = min(limit, 500)  # Server-side hard cap

        items, total = await _concurrent_fetch(
            self._repo,
            risk_tier=risk_tier,
            user_id=user_id,
            since=since,
            limit=limit,
            offset=offset,
        )

        logger.info(
            "Alert list query",
            extra={
                "risk_tier": risk_tier,
                "user_id": user_id,
                "result_count": len(items),
                "total": total,
                "limit": limit,
                "offset": offset,
            },
        )

        return {
            "items": [a.dict() for a in items],
            "total": total,
            "limit": limit,
            "offset": offset,
        }


async def _concurrent_fetch(
    repo: AlertRepository,
    *,
    risk_tier: Optional[RiskTier],
    user_id: Optional[str],
    since: Optional[datetime],
    limit: int,
    offset: int,
) -> tuple[List[FraudAlert], int]:
    """Run items fetch and count concurrently to minimise DB round-trips."""
    import asyncio

    items_task = asyncio.create_task(
        repo.fetch_alerts(
            risk_tier=risk_tier,
            user_id=user_id,
            since=since,
            limit=limit,
            offset=offset,
        )
    )
    count_task = asyncio.create_task(
        repo.count_alerts(risk_tier=risk_tier, user_id=user_id, since=since)
    )
    items, total = await asyncio.gather(items_task, count_task)
    return items, total
