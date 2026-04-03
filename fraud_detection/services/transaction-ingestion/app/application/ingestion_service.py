"""
Transaction Ingestion Service — Application Layer

Orchestrates the ingestion flow: validate → produce to Kafka.
This layer is intentionally free of framework concerns (FastAPI lives
in the infrastructure layer).
"""

from __future__ import annotations

import logging
import time
from typing import Protocol

from shared.models import RawTransaction

logger = logging.getLogger(__name__)


class TransactionProducer(Protocol):
    """Port: anything that can publish a RawTransaction event."""

    async def publish(self, transaction: RawTransaction) -> None:
        ...


class IngestionService:
    """
    Application service responsible for accepting and forwarding transactions.

    Responsibilities:
    - Accept a validated RawTransaction domain object.
    - Delegate Kafka publishing to the injected producer port.
    - Return the transaction_id for client acknowledgement.
    - Emit structured log lines for every ingested event.

    This class contains no I/O itself — it is fully unit-testable by
    injecting a mock TransactionProducer.
    """

    def __init__(self, producer: TransactionProducer) -> None:
        self._producer = producer

    async def ingest(self, transaction: RawTransaction) -> str:
        """
        Ingest a single transaction.

        Args:
            transaction: Validated domain transaction object.

        Returns:
            The transaction_id string, to be echoed back to the caller.

        Raises:
            RuntimeError: If Kafka produce fails after retries.
        """
        t0 = time.perf_counter()
        await self._producer.publish(transaction)
        elapsed_ms = (time.perf_counter() - t0) * 1000

        logger.info(
            "Transaction ingested",
            extra={
                "transaction_id": transaction.transaction_id,
                "user_id": transaction.user_id,
                "amount": transaction.amount,
                "currency": transaction.currency,
                "channel": transaction.channel,
                "produce_latency_ms": round(elapsed_ms, 2),
            },
        )
        return transaction.transaction_id
