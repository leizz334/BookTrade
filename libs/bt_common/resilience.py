"""Reusable resilience primitives for BT3 internal RPCs: three-state circuit breaker and concurrency bulkhead.

Strict invariants:
- Low-cardinality Prometheus labels ONLY: (caller, target) and bounded state/reason enums.
- Never includes user_id, order_id, reservation_id, tokens, or raw URLs in metrics.
- 4xx business responses (e.g. 404/409/403) are healthy service replies and MUST NOT trip breakers.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from enum import IntEnum
import time

from prometheus_client import Counter, Gauge

from .telemetry import emit


class CircuitState(IntEnum):
    CLOSED = 0
    HALF_OPEN = 1
    OPEN = 2


BT3_CB_STATE = Gauge(
    "bt3_circuit_breaker_state",
    "Internal RPC circuit breaker state (0=closed, 1=half_open, 2=open)",
    ("caller", "target"),
)
BT3_CB_TRANSITIONS = Counter(
    "bt3_circuit_breaker_transitions_total",
    "Internal RPC circuit breaker state transitions",
    ("caller", "target", "to_state"),
)
BT3_CB_REJECTED = Counter(
    "bt3_circuit_breaker_rejected_total",
    "Internal RPC calls rejected immediately by an open/saturated circuit breaker",
    ("caller", "target"),
)
BT3_BULKHEAD_INFLIGHT = Gauge(
    "bt3_bulkhead_inflight",
    "Current in-flight internal RPC calls held inside bulkhead",
    ("caller", "target"),
)
BT3_BULKHEAD_LIMIT = Gauge(
    "bt3_bulkhead_limit",
    "Configured maximum concurrent internal RPC calls allowed by bulkhead",
    ("caller", "target"),
)
BT3_BULKHEAD_REJECTED = Counter(
    "bt3_bulkhead_rejected_total",
    "Internal RPC calls rejected due to bulkhead concurrency saturation",
    ("caller", "target"),
)
BT3_RPC_RETRIES = Counter(
    "bt3_internal_rpc_retries_total",
    "Bounded retry attempts executed on internal HTTPX RPCs",
    ("caller", "target", "method", "reason"),
)


@dataclass(frozen=True)
class CircuitBreakerConfig:
    failure_threshold: int = 5
    recovery_timeout: float = 10.0
    half_open_max_calls: int = 2
    success_threshold: int = 2

    def __post_init__(self) -> None:
        if self.failure_threshold < 1:
            raise ValueError("failure_threshold must be >= 1")
        if self.recovery_timeout <= 0:
            raise ValueError("recovery_timeout must be > 0")
        if self.half_open_max_calls < 1:
            raise ValueError("half_open_max_calls must be >= 1")
        if self.success_threshold < 1:
            raise ValueError("success_threshold must be >= 1")


class CircuitBreaker:
    """Three-state (CLOSED / OPEN / HALF_OPEN) circuit breaker for async internal RPCs."""

    def __init__(
        self,
        *,
        caller_service: str,
        target_service: str,
        config: CircuitBreakerConfig = CircuitBreakerConfig(),
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.caller_service = caller_service
        self.target_service = target_service
        self.config = config
        self._clock = clock
        self._state = CircuitState.CLOSED
        self._consecutive_failures = 0
        self._opened_at: float | None = None
        self._half_open_inflight = 0
        self._half_open_successes = 0
        BT3_CB_STATE.labels(caller_service, target_service).set(int(self._state))

    @property
    def state(self) -> CircuitState:
        if (
            self._state == CircuitState.OPEN
            and self._opened_at is not None
            and (self._clock() - self._opened_at) >= self.config.recovery_timeout
        ):
            return CircuitState.HALF_OPEN
        return self._state

    def _transition(self, target_state: CircuitState, *, reason: str) -> None:
        if self._state == target_state:
            return
        prev = self._state
        self._state = target_state
        if target_state == CircuitState.OPEN:
            self._opened_at = self._clock()
            self._half_open_inflight = 0
            self._half_open_successes = 0
        elif target_state == CircuitState.HALF_OPEN:
            self._half_open_inflight = 0
            self._half_open_successes = 0
        elif target_state == CircuitState.CLOSED:
            self._consecutive_failures = 0
            self._opened_at = None
            self._half_open_inflight = 0
            self._half_open_successes = 0

        BT3_CB_STATE.labels(self.caller_service, self.target_service).set(int(target_state))
        BT3_CB_TRANSITIONS.labels(self.caller_service, self.target_service, target_state.name.lower()).inc()
        emit(
            "circuit_breaker.transition",
            service=self.caller_service,
            target=self.target_service,
            from_state=prev.name.lower(),
            to_state=target_state.name.lower(),
            reason=reason,
        )

    def acquire_permit(self) -> tuple[bool, bool]:
        """Attempt to acquire a call permit.

        Returns (allowed, is_half_open_probe).
        """
        now = self._clock()
        if self._state == CircuitState.CLOSED:
            return True, False

        if self._state == CircuitState.OPEN:
            if self._opened_at is not None and (now - self._opened_at) >= self.config.recovery_timeout:
                self._transition(CircuitState.HALF_OPEN, reason="recovery_timeout_elapsed")
            else:
                BT3_CB_REJECTED.labels(self.caller_service, self.target_service).inc()
                return False, False

        # HALF_OPEN: admit only bounded concurrent probe calls.
        if self._half_open_inflight < self.config.half_open_max_calls:
            self._half_open_inflight += 1
            return True, True

        BT3_CB_REJECTED.labels(self.caller_service, self.target_service).inc()
        return False, False

    def record_success(self, *, was_half_open: bool = False) -> None:
        if was_half_open and self._half_open_inflight > 0:
            self._half_open_inflight -= 1
        if self._state == CircuitState.HALF_OPEN:
            self._half_open_successes += 1
            if self._half_open_successes >= self.config.success_threshold:
                self._transition(CircuitState.CLOSED, reason="half_open_probes_succeeded")
        elif self._state == CircuitState.CLOSED:
            self._consecutive_failures = 0

    def record_failure(self, *, was_half_open: bool = False, reason: str = "upstream_error") -> None:
        if was_half_open and self._half_open_inflight > 0:
            self._half_open_inflight -= 1
        if self._state == CircuitState.HALF_OPEN:
            self._transition(CircuitState.OPEN, reason=f"half_open_probe_failed:{reason}")
            return
        if self._state == CircuitState.CLOSED:
            self._consecutive_failures += 1
            if self._consecutive_failures >= self.config.failure_threshold:
                self._transition(CircuitState.OPEN, reason=f"failure_threshold_reached:{reason}")

    def release_aborted(self, *, was_half_open: bool = False) -> None:
        """Release half-open probe slot if request was cancelled or rejected by bulkhead before RPC."""
        if was_half_open and self._half_open_inflight > 0:
            self._half_open_inflight -= 1

    def reset(self) -> None:
        self._state = CircuitState.CLOSED
        self._consecutive_failures = 0
        self._opened_at = None
        self._half_open_inflight = 0
        self._half_open_successes = 0
        BT3_CB_STATE.labels(self.caller_service, self.target_service).set(0)

    def snapshot(self) -> dict[str, object]:
        return {
            "state": self.state.name.lower(),
            "consecutive_failures": self._consecutive_failures,
            "failure_threshold": self.config.failure_threshold,
            "recovery_timeout": self.config.recovery_timeout,
            "half_open_max_calls": self.config.half_open_max_calls,
            "success_threshold": self.config.success_threshold,
        }


class BulkheadFullError(Exception):
    """Raised when a concurrency bulkhead rejects a call after acquire_timeout."""


@dataclass(frozen=True)
class BulkheadConfig:
    max_concurrent: int = 16
    acquire_timeout: float = 0.05

    def __post_init__(self) -> None:
        if self.max_concurrent < 1:
            raise ValueError("max_concurrent must be >= 1")
        if self.acquire_timeout < 0:
            raise ValueError("acquire_timeout must be >= 0")


class ConcurrencyBulkhead:
    """Bounded concurrency isolator preventing slow upstreams from exhausting shared resources."""

    def __init__(
        self,
        *,
        caller_service: str,
        target_service: str,
        config: BulkheadConfig = BulkheadConfig(),
    ) -> None:
        self.caller_service = caller_service
        self.target_service = target_service
        self.config = config
        self._sem = asyncio.Semaphore(config.max_concurrent)
        self._inflight = 0
        BT3_BULKHEAD_LIMIT.labels(caller_service, target_service).set(config.max_concurrent)
        BT3_BULKHEAD_INFLIGHT.labels(caller_service, target_service).set(0)

    @property
    def inflight(self) -> int:
        return self._inflight

    @asynccontextmanager
    async def acquire(self):
        try:
            if self.config.acquire_timeout == 0:
                if self._sem.locked():
                    raise TimeoutError()
                await self._sem.acquire()
            else:
                await asyncio.wait_for(self._sem.acquire(), timeout=self.config.acquire_timeout)
        except TimeoutError as exc:
            BT3_BULKHEAD_REJECTED.labels(self.caller_service, self.target_service).inc()
            raise BulkheadFullError(
                f"Bulkhead saturated for {self.caller_service}->{self.target_service} "
                f"(limit={self.config.max_concurrent})"
            ) from exc

        self._inflight += 1
        BT3_BULKHEAD_INFLIGHT.labels(self.caller_service, self.target_service).set(self._inflight)
        try:
            yield
        finally:
            self._inflight = max(0, self._inflight - 1)
            BT3_BULKHEAD_INFLIGHT.labels(self.caller_service, self.target_service).set(self._inflight)
            self._sem.release()

    def snapshot(self) -> dict[str, object]:
        return {
            "max_concurrent": self.config.max_concurrent,
            "acquire_timeout": self.config.acquire_timeout,
            "inflight": self._inflight,
        }
