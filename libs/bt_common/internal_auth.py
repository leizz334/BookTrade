"""Service-to-service HMAC authentication for /internal/v1/* endpoints.

Strictly separate from end-user Bearer JWTs. External callers cannot forge
these headers because Nginx both blocks /internal/ and strips X-Internal-*.
"""

from collections.abc import Callable
from hashlib import sha256
from hmac import compare_digest, digest
import time

from fastapi import Depends, Request

from .errors import InsufficientPermission, InvalidToken

HEADER_SERVICE = "X-Internal-Service"
HEADER_TIMESTAMP = "X-Internal-Timestamp"
HEADER_SIGNATURE = "X-Internal-Signature"
DEFAULT_MAX_SKEW_SECONDS = 60


def _signature_payload(service_name: str, method: str, path: str, timestamp: str, body: bytes) -> bytes:
    body_hash = sha256(body).hexdigest()
    return f"bt3.internal.v1:{service_name}:{method.upper()}:{path}:{timestamp}:{body_hash}".encode("utf-8")


def sign_internal_request(
    *,
    secret: str,
    service_name: str,
    method: str,
    path: str,
    body: bytes = b"",
    now: int | None = None,
) -> dict[str, str]:
    if not secret:
        raise ValueError("Internal service secret must be configured")
    timestamp = str(int(time.time()) if now is None else int(now))
    sig = digest(secret.encode("utf-8"), _signature_payload(service_name, method, path, timestamp, body), "sha256").hex()
    return {
        HEADER_SERVICE: service_name,
        HEADER_TIMESTAMP: timestamp,
        HEADER_SIGNATURE: sig,
    }


async def verify_internal_request(
    request: Request,
    *,
    secret: str,
    allowed_services: set[str] | None = None,
    max_skew_seconds: int = DEFAULT_MAX_SKEW_SECONDS,
) -> str:
    if not secret:
        raise InvalidToken()
    caller = (request.headers.get(HEADER_SERVICE) or "").strip()
    ts_raw = (request.headers.get(HEADER_TIMESTAMP) or "").strip()
    provided_sig = (request.headers.get(HEADER_SIGNATURE) or "").strip()
    if not caller or not ts_raw or not provided_sig:
        raise InvalidToken()
    try:
        ts = int(ts_raw)
    except ValueError:
        raise InvalidToken() from None
    if abs(int(time.time()) - ts) > max_skew_seconds:
        raise InvalidToken()
    body = await request.body()
    expected = digest(
        secret.encode("utf-8"),
        _signature_payload(caller, request.method, request.url.path, ts_raw, body),
        "sha256",
    ).hex()
    if not compare_digest(provided_sig, expected):
        raise InvalidToken()
    if allowed_services is not None and caller not in allowed_services:
        raise InsufficientPermission()
    return caller


def require_internal_service(
    secret_provider: Callable[[], str],
    *,
    allowed_services: set[str] | None = None,
    max_skew_seconds: int = DEFAULT_MAX_SKEW_SECONDS,
):
    async def dependency(request: Request) -> str:
        return await verify_internal_request(
            request,
            secret=secret_provider(),
            allowed_services=allowed_services,
            max_skew_seconds=max_skew_seconds,
        )

    return Depends(dependency)
