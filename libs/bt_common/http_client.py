"""Base internal HTTPX client with pooling, staged timeouts, HMAC signing, and safe-read retries."""

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
import json
from time import perf_counter
from typing import Any

import httpx

from .internal_auth import sign_internal_request
from .telemetry import BT3_INTERNAL_RPC, BT3_INTERNAL_RPC_ERRORS, request_id_var, traceparent_var

RETRYABLE_STATUS_CODES = frozenset({502, 503, 504})


class InternalClientError(Exception):
    """Base error raised by InternalHTTPClient."""


class InternalTimeoutError(InternalClientError):
    """Raised when an internal RPC exceeds its connect/read timeout."""


class InternalTransportError(InternalClientError):
    """Raised on connection/protocol transport failure."""


@dataclass(frozen=True)
class TimeoutProfile:
    connect: float = 0.3
    read: float = 1.0
    write: float = 1.0
    pool: float = 0.5

    def to_httpx(self) -> httpx.Timeout:
        return httpx.Timeout(connect=self.connect, read=self.read, write=self.write, pool=self.pool)


class InternalHTTPClient:
    """Reusable pooled async HTTPX client for service-to-service /internal/v1/* calls."""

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
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.caller_service = caller_service
        self.target_service = target_service
        self.base_url = base_url.rstrip("/")
        self._secret = internal_secret
        self._default_timeout = timeout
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
        tp = traceparent_var.get()
        if tp:
            headers["traceparent"] = tp
        if extra_headers:
            headers.update(extra_headers)
        return headers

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
    ) -> httpx.Response:
        upper = method.upper()
        if safe_read_retries > 0 and upper != "GET":
            raise ValueError("Automatic retries in base InternalHTTPClient are restricted to safe GET reads")
        body = b""
        req_headers: dict[str, str] = {}
        if json_body is not None:
            body = json.dumps(json_body, separators=(",", ":"), default=str).encode("utf-8")
            req_headers["Content-Type"] = "application/json"
        if headers:
            req_headers.update(headers)

        profile = timeout or self._default_timeout
        eff_timeout = profile.to_httpx()
        total_deadline = profile.connect + profile.read + profile.write
        attempts = 1 + max(0, safe_read_retries)
        for attempt in range(attempts):
            signed_headers = self._build_headers(upper, path, body, req_headers)
            started = perf_counter()
            try:
                async with asyncio.timeout(total_deadline):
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
                    perf_counter() - started
                )
                if attempt + 1 < attempts:
                    await asyncio.sleep(0.05 * (attempt + 1))
                    continue
                raise InternalTimeoutError(f"{self.target_service} {upper} {path} timed out") from exc
            except httpx.HTTPError as exc:
                BT3_INTERNAL_RPC_ERRORS.labels(self.caller_service, self.target_service, "transport").inc()
                BT3_INTERNAL_RPC.labels(self.caller_service, self.target_service, upper, "error").observe(
                    perf_counter() - started
                )
                if attempt + 1 < attempts:
                    await asyncio.sleep(0.05 * (attempt + 1))
                    continue
                raise InternalTransportError(f"{self.target_service} {upper} {path} failed: {type(exc).__name__}") from exc

            BT3_INTERNAL_RPC.labels(
                self.caller_service, self.target_service, upper, str(response.status_code)
            ).observe(perf_counter() - started)
            if response.status_code in RETRYABLE_STATUS_CODES and attempt + 1 < attempts:
                await asyncio.sleep(0.05 * (attempt + 1))
                continue
            return response

        raise InternalTransportError(f"{self.target_service} {upper} {path} exhausted attempts")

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
    ) -> httpx.Response:
        return await self.request(
            "POST",
            path,
            json_body=json_body,
            headers=headers,
            timeout=timeout,
            safe_read_retries=0,
        )

    async def aclose(self) -> None:
        await self._client.aclose()
