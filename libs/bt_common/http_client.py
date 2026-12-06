"""Governed internal HTTPX client: pooling, staged timeouts, HMAC signing, bounded retries,
three-state circuit breaker (CLOSED/OPEN/HALF_OPEN), and concurrency bulkhead.

Safety invariants:
- InternalCircuitOpenError and InternalBulkheadError subclass InternalClientError so Saga recovery,
  deletion barriers, and fail-closed auth treat them as unknown/unavailable — NEVER as business rejection.
- 4xx business responses (403/404/409) are healthy replies and NEVER trip the circuit breaker or retry.
- Retries are strictly bounded (<= 2) and permitted ONLY for safe GET/HEAD reads or explicitly marked
  idempotent writes (`idempotent_write=True`).
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
import json
import random
from time import perf_counter
from typing import Any

import httpx
from opentelemetry.trace import SpanKind, Status, StatusCode

from .internal_auth import sign_internal_request
from .resilience import (
    BT3_RPC_RETRIES,
    BulkheadConfig,
    BulkheadFullError,
    CircuitBreaker,
    CircuitBreakerConfig,
    CircuitState,
    ConcurrencyBulkhead,
)
from .telemetry import BT3_INTERNAL_RPC, BT3_INTERNAL_RPC_ERRORS, emit, request_id_var, traceparent_var
from .tracing import current_traceparent, normalize_path_template, set_safe_attributes, start_span

RETRYABLE_STATUS_CODES = frozenset({502, 503, 504})
MAX_BOUNDED_RETRIES = 2


class InternalClientError(Exception):
    """Base error raised by InternalHTTPClient (always represents unavailable/unknown, never business rejection)."""


class InternalTimeoutError(InternalClientError):
    """Raised when an internal RPC exceeds its connect/read/overall timeout budget."""


class InternalTransportError(InternalClientError):
    """Raised on connection/protocol transport failure."""


class InternalCircuitOpenError(InternalClientError):
    """Raised immediately when the target circuit breaker is OPEN or half-open probes are saturated."""


class InternalBulkheadError(InternalClientError):
    """Raised immediately when the caller->target concurrency bulkhead is saturated."""


@dataclass(frozen=True)
class TimeoutProfile:
    connect: float = 0.3
    read: float = 1.0
    write: float = 0.5
    pool: float = 0.4
    total: float | None = None

    @property
    def overall_budget(self) -> float:
        if self.total is not None:
            return self.total
        return round(self.connect + self.read + self.write, 3)

    def to_httpx(self) -> httpx.Timeout:
        return httpx.Timeout(connect=self.connect, read=self.read, write=self.write, pool=self.pool)


# Explicit, audited timeout budgets for BT3 service-to-service paths.
READ_SUMMARY_TIMEOUT = TimeoutProfile(connect=0.25, read=0.8, write=0.4, pool=0.3, total=1.5)
RESERVATION_RPC_TIMEOUT = TimeoutProfile(connect=0.3, read=1.2, write=0.5, pool=0.4, total=2.0)
BARRIER_RPC_TIMEOUT = TimeoutProfile(connect=0.3, read=1.5, write=0.5, pool=0.4, total=2.2)
RECOVERY_RPC_TIMEOUT = TimeoutProfile(connect=0.3, read=1.2, write=0.5, pool=0.4, total=2.0)


class InternalHTTPClient:
    """Reusable governed async HTTPX client for service-to-service /internal/v1/* calls."""

    def __init__(
        self,
        *,
        caller_service: str,
        target_service: str,
        base_url: str,
        internal_secret: str | Callable[[], str],
        timeout: TimeoutProfile = TimeoutProfile(),
        max_connections: int = 20,
        max_keepalive_connections: int = 10,
        circuit_breaker: CircuitBreaker | CircuitBreakerConfig | None = None,
        bulkhead: ConcurrencyBulkhead | BulkheadConfig | None = None,
        retry_backoff_base: float = 0.05,
        retry_max_backoff: float = 0.25,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.caller_service = caller_service
        self.target_service = target_service
        self.base_url = base_url.rstrip("/")
        self._secret = internal_secret
        self._default_timeout = timeout
        self._retry_backoff_base = max(0.0, retry_backoff_base)
        self._retry_max_backoff = max(self._retry_backoff_base, retry_max_backoff)

        if isinstance(circuit_breaker, CircuitBreaker):
            self.circuit_breaker = circuit_breaker
        else:
            cb_cfg = circuit_breaker if isinstance(circuit_breaker, CircuitBreakerConfig) else CircuitBreakerConfig()
            self.circuit_breaker = CircuitBreaker(
                caller_service=caller_service,
                target_service=target_service,
                config=cb_cfg,
            )

        if isinstance(bulkhead, ConcurrencyBulkhead):
            self.bulkhead = bulkhead
        else:
            bh_cfg = (
                bulkhead
                if isinstance(bulkhead, BulkheadConfig)
                else BulkheadConfig(max_concurrent=max(1, max_connections), acquire_timeout=0.05)
            )
            self.bulkhead = ConcurrencyBulkhead(
                caller_service=caller_service,
                target_service=target_service,
                config=bh_cfg,
            )

        limits = httpx.Limits(
            max_connections=max_connections,
            max_keepalive_connections=max_keepalive_connections,
            keepalive_expiry=30.0,
        )
        self._client = httpx.AsyncClient(
            base_url=self.base_url,
            timeout=timeout.to_httpx(),
            limits=limits,
            transport=transport,
        )

    def _get_secret(self) -> str:
        return self._secret() if callable(self._secret) else self._secret

    def _build_headers(
        self,
        method: str,
        path: str,
        body: bytes,
        extra_headers: dict[str, str] | None = None,
    ) -> dict[str, str]:
        headers = sign_internal_request(
            secret=self._get_secret(),
            service_name=self.caller_service,
            method=method,
            path=path,
            body=body,
        )
        req_id = request_id_var.get()
        if req_id:
            headers["X-Request-ID"] = req_id
        tp = current_traceparent() or traceparent_var.get()
        if tp:
            headers["traceparent"] = tp
        if extra_headers:
            headers.update(extra_headers)
        return headers

    def _retry_delay(self, attempt: int) -> float:
        if self._retry_backoff_base <= 0:
            return 0.0
        base = min(self._retry_max_backoff, self._retry_backoff_base * (2**attempt))
        return min(self._retry_max_backoff, base + random.uniform(0.0, self._retry_backoff_base * 0.5))

    def governance_snapshot(self) -> dict[str, Any]:
        return {
            "caller": self.caller_service,
            "target": self.target_service,
            "timeout": {
                "connect": self._default_timeout.connect,
                "read": self._default_timeout.read,
                "write": self._default_timeout.write,
                "pool": self._default_timeout.pool,
                "overall_budget": self._default_timeout.overall_budget,
            },
            "circuit_breaker": self.circuit_breaker.snapshot(),
            "bulkhead": self.bulkhead.snapshot(),
        }

    async def request(
        self,
        method: str,
        path: str,
        *,
        json_body: Any | None = None,
        params: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        timeout: TimeoutProfile | None = None,
        safe_read_retries: int = 0,
        idempotent_write: bool = False,
    ) -> httpx.Response:
        upper = method.upper()
        if safe_read_retries > 0 and upper not in ("GET", "HEAD") and not idempotent_write:
            raise ValueError(
                "Automatic retries in InternalHTTPClient are restricted to safe GET/HEAD reads "
                "or explicitly marked idempotent writes (idempotent_write=True)"
            )
        bounded_retries = min(MAX_BOUNDED_RETRIES, max(0, int(safe_read_retries)))
        body = b""
        req_headers: dict[str, str] = {}
        if json_body is not None:
            body = json.dumps(json_body, separators=(",", ":"), default=str).encode("utf-8")
            req_headers["Content-Type"] = "application/json"
        if headers:
            req_headers.update(headers)

        profile = timeout or self._default_timeout
        eff_timeout = profile.to_httpx()
        overall_budget = profile.overall_budget
        call_started = perf_counter()
        norm_path = normalize_path_template(path)

        with start_span(
            f"RPC {self.caller_service}->{self.target_service} {upper} {norm_path}",
            service=self.caller_service,
            kind=SpanKind.CLIENT,
            attributes={
                "bt3.caller": self.caller_service,
                "bt3.target": self.target_service,
                "http.request.method": upper,
                "url.path": norm_path,
            },
        ) as rpc_span:
            allowed, is_half_open = self.circuit_breaker.acquire_permit()
            if not allowed:
                BT3_INTERNAL_RPC_ERRORS.labels(self.caller_service, self.target_service, "circuit_open").inc()
                set_safe_attributes(rpc_span, {"bt3.rpc.rejected": "circuit_open"})
                rpc_span.set_status(Status(StatusCode.ERROR, "circuit_open"))
                emit(
                    "internal_rpc.circuit_open",
                    service=self.caller_service,
                    target=self.target_service,
                    method=upper,
                )
                raise InternalCircuitOpenError(f"Circuit breaker OPEN for {self.caller_service}->{self.target_service}")

            try:
                async with self.bulkhead.acquire():
                    attempts = 1 + bounded_retries
                    for attempt in range(attempts):
                        remaining = overall_budget - (perf_counter() - call_started)
                        if remaining <= 0.005:
                            BT3_INTERNAL_RPC_ERRORS.labels(self.caller_service, self.target_service, "timeout").inc()
                            self.circuit_breaker.record_failure(was_half_open=is_half_open, reason="overall_budget")
                            raise InternalTimeoutError(
                                f"{self.target_service} {upper} {path} exceeded overall budget ({overall_budget}s)"
                            )

                        signed_headers = self._build_headers(upper, path, body, req_headers)
                        attempt_started = perf_counter()
                        try:
                            async with asyncio.timeout(remaining):
                                response = await self._client.request(
                                    upper,
                                    path,
                                    content=body if json_body is not None else None,
                                    params=params,
                                    headers=signed_headers,
                                    timeout=eff_timeout,
                                )
                        except (httpx.TimeoutException, TimeoutError) as exc:
                            BT3_INTERNAL_RPC_ERRORS.labels(self.caller_service, self.target_service, "timeout").inc()
                            BT3_INTERNAL_RPC.labels(self.caller_service, self.target_service, upper, "timeout").observe(
                                perf_counter() - attempt_started
                            )
                            if (
                                attempt + 1 < attempts
                                and not is_half_open
                                and self.circuit_breaker.state != CircuitState.OPEN
                            ):
                                delay = self._retry_delay(attempt)
                                if (perf_counter() - call_started) + delay + 0.05 < overall_budget:
                                    BT3_RPC_RETRIES.labels(
                                        self.caller_service, self.target_service, upper, "timeout"
                                    ).inc()
                                    if delay > 0:
                                        await asyncio.sleep(delay)
                                    continue
                            self.circuit_breaker.record_failure(was_half_open=is_half_open, reason="timeout")
                            raise InternalTimeoutError(f"{self.target_service} {upper} {path} timed out") from exc
                        except httpx.HTTPError as exc:
                            BT3_INTERNAL_RPC_ERRORS.labels(self.caller_service, self.target_service, "transport").inc()
                            BT3_INTERNAL_RPC.labels(self.caller_service, self.target_service, upper, "error").observe(
                                perf_counter() - attempt_started
                            )
                            if (
                                attempt + 1 < attempts
                                and not is_half_open
                                and self.circuit_breaker.state != CircuitState.OPEN
                            ):
                                delay = self._retry_delay(attempt)
                                if (perf_counter() - call_started) + delay + 0.05 < overall_budget:
                                    BT3_RPC_RETRIES.labels(
                                        self.caller_service, self.target_service, upper, "transport"
                                    ).inc()
                                    if delay > 0:
                                        await asyncio.sleep(delay)
                                    continue
                            self.circuit_breaker.record_failure(was_half_open=is_half_open, reason="transport")
                            raise InternalTransportError(
                                f"{self.target_service} {upper} {path} failed: {type(exc).__name__}"
                            ) from exc

                        BT3_INTERNAL_RPC.labels(
                            self.caller_service, self.target_service, upper, str(response.status_code)
                        ).observe(perf_counter() - attempt_started)

                        if (
                            response.status_code in RETRYABLE_STATUS_CODES
                            and attempt + 1 < attempts
                            and not is_half_open
                            and self.circuit_breaker.state != CircuitState.OPEN
                        ):
                            delay = self._retry_delay(attempt)
                            if (perf_counter() - call_started) + delay + 0.05 < overall_budget:
                                BT3_RPC_RETRIES.labels(
                                    self.caller_service, self.target_service, upper, f"http_{response.status_code}"
                                ).inc()
                                if delay > 0:
                                    await asyncio.sleep(delay)
                                continue

                        set_safe_attributes(
                            rpc_span,
                            {
                                "http.response.status_code": response.status_code,
                                "bt3.rpc.attempts": attempt + 1,
                            },
                        )
                        if response.status_code >= 500:
                            rpc_span.set_status(Status(StatusCode.ERROR, f"http_{response.status_code}"))
                            self.circuit_breaker.record_failure(
                                was_half_open=is_half_open, reason=f"http_{response.status_code}"
                            )
                        else:
                            # 2xx, 3xx, and 4xx business outcomes (403/404/409) are healthy service replies.
                            self.circuit_breaker.record_success(was_half_open=is_half_open)
                        return response

                    self.circuit_breaker.record_failure(was_half_open=is_half_open, reason="attempts_exhausted")
                    raise InternalTransportError(f"{self.target_service} {upper} {path} exhausted attempts")
            except BulkheadFullError as exc:
                self.circuit_breaker.release_aborted(was_half_open=is_half_open)
                BT3_INTERNAL_RPC_ERRORS.labels(self.caller_service, self.target_service, "bulkhead").inc()
                set_safe_attributes(rpc_span, {"bt3.rpc.rejected": "bulkhead"})
                emit(
                    "internal_rpc.bulkhead_rejected",
                    service=self.caller_service,
                    target=self.target_service,
                    method=upper,
                )
                raise InternalBulkheadError(str(exc)) from exc
            except asyncio.CancelledError:
                self.circuit_breaker.release_aborted(was_half_open=is_half_open)
                raise

    async def get(
        self,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        timeout: TimeoutProfile | None = None,
        retries: int = 1,
    ) -> httpx.Response:
        return await self.request(
            "GET",
            path,
            params=params,
            headers=headers,
            timeout=timeout,
            safe_read_retries=retries,
        )

    async def post(
        self,
        path: str,
        *,
        json_body: Any | None = None,
        headers: dict[str, str] | None = None,
        timeout: TimeoutProfile | None = None,
        idempotent: bool = False,
        retries: int = 0,
    ) -> httpx.Response:
        return await self.request(
            "POST",
            path,
            json_body=json_body,
            headers=headers,
            timeout=timeout,
            safe_read_retries=retries,
            idempotent_write=idempotent,
        )

    async def aclose(self) -> None:
        await self._client.aclose()
