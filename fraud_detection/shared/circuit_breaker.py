"""
Shared Async Circuit Breaker Pattern

Provides a lightweight, state-machine based circuit breaker to fail-fast
on remote infrastructure dependencies (Redis, Postgres) during outages,
preventing thread starvation to services upstream.
"""

from __future__ import annotations

import asyncio
import logging
import time
from enum import Enum
from functools import wraps
from typing import Any, Callable, TypeVar

logger = logging.getLogger(__name__)

T = TypeVar("T")


class CircuitState(Enum):
    CLOSED = "closed"      # Normal operation: requests pass through
    OPEN = "open"          # Failing: requests are fast-failed immediately
    HALF_OPEN = "half_open"  # Testing recovery: allows a single probe request


class CircuitBreakerOpenException(Exception):
    """Raised when the circuit breaker is OPEN, failing the request immediately."""
    pass


class AsyncCircuitBreaker:
    """
    An async context manager and decorator for the Circuit Breaker pattern.

    State flow:
    - CLOSED → OPEN if `failure_threshold` sequential errors occur.
    - OPEN rejects all calls immediately with CircuitBreakerOpenException.
    - OPEN → HALF_OPEN after `recovery_timeout_secs` elapsed.
    - HALF_OPEN allows 1 request. If success → CLOSED. If failure → OPEN.

    Thread safety: Suitable for asyncio (runs on single event loop thread).
    """

    def __init__(
        self,
        name: str,
        failure_threshold: int = 5,
        recovery_timeout_secs: float = 10.0,
        expected_exceptions: tuple[type[Exception], ...] = (Exception,),
    ):
        self._name = name
        self._failure_threshold = failure_threshold
        self._recovery_timeout = recovery_timeout_secs
        self._expected_exceptions = expected_exceptions

        self._state = CircuitState.CLOSED
        self._failures = 0
        self._last_failure_time = 0.0

    def _trip(self, reason: str) -> None:
        """Move to OPEN state."""
        self._state = CircuitState.OPEN
        self._last_failure_time = time.monotonic()
        logger.error(
            "CircuitBreaker [%s] OPENED. Prevents requests for %ds. Reason: %s",
            self._name, self._recovery_timeout, reason
        )

    def _reset(self) -> None:
        """Reset to CLOSED state."""
        if self._state != CircuitState.CLOSED:
            logger.info("CircuitBreaker [%s] CLOSED. Recovered from failure.", self._name)
        self._state = CircuitState.CLOSED
        self._failures = 0

    def _record_failure(self, exc: Exception) -> None:
        """Record a failure and potentially trip the circuit."""
        if not isinstance(exc, self._expected_exceptions):
            return  # Ignore business logic errors, only trip on expected infra errors

        self._failures += 1
        if self._state == CircuitState.HALF_OPEN:
            # A single failure in HALF_OPEN immediately trips it back to OPEN
            self._trip(f"Probe failed: {exc}")
        elif self._state == CircuitState.CLOSED and self._failures >= self._failure_threshold:
            self._trip(f"Failed {self._failures} times: {exc}")

    def _check_state(self) -> None:
        """Determine if request is allowed based on current state."""
        if self._state == CircuitState.OPEN:
            elapsed = time.monotonic() - self._last_failure_time
            if elapsed >= self._recovery_timeout:
                # Time to test recovery
                logger.warning(
                    "CircuitBreaker [%s] HALF-OPEN. Testing backend recovery...",
                    self._name
                )
                self._state = CircuitState.HALF_OPEN
            else:
                raise CircuitBreakerOpenException(
                    f"Circuit '{self._name}' is OPEN. Fast-failing."
                )

    async def __aenter__(self) -> "AsyncCircuitBreaker":
        self._check_state()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        if exc_type is None:
            # Success
            if self._state == CircuitState.HALF_OPEN:
                self._reset()
            # In CLOSED state, a success resets the sequential failure counter
            self._failures = 0
        elif isinstance(exc_val, CircuitBreakerOpenException):
            # The circuit was already open, don't count this as a new backend failure
            pass
        else:
            # Backend failure occurred
            self._record_failure(exc_val)

    def __call__(self, func: Callable[..., Any]) -> Callable[..., Any]:
        """Allow use as a decorator."""
        @wraps(func)
        async def async_wrapper(*args, **kwargs):
            async with self:
                return await func(*args, **kwargs)
        return async_wrapper
