"""Low-cardinality metrics and log-only correlation identifiers."""

import json
import logging
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import UTC, datetime
from uuid import UUID

from prometheus_client import Counter, Histogram

trace: ContextVar[UUID | None] = ContextVar("booktrade_trace", default=None)
logger = logging.getLogger("booktrade.events")
logger.setLevel(logging.INFO)
logger.propagate = False
if not logger.handlers:
    logger.addHandler(logging.StreamHandler())

HTTP = Histogram("booktrade_http_seconds", "Application HTTP time to response headers", ("route", "method", "status"),
                 buckets=(.005, .01, .025, .05, .1, .25, .5, 1, 2, 5, 10))
CACHE = Counter("booktrade_cache_events_total", "Cache outcomes and origin protection", ("outcome",))
REDIS_ERRORS = Counter("booktrade_redis_errors_total", "Cache Redis failures", ("operation",))
ORIGIN = Histogram("booktrade_cache_origin_seconds", "Time spent loading from PostgreSQL")
ORDERS = Counter("booktrade_orders_committed_total", "New orders committed, never includes replays", ("lane",))
PUBLISH = Counter("booktrade_outbox_publish_total", "Outbox broker publish attempts", ("outcome",))
STREAM = Histogram("booktrade_stream_delivery_seconds", "Age of a flash request at ACK, including replays", ("outcome",))
TASKS = Histogram("booktrade_celery_task_seconds", "Celery execution duration", ("task", "outcome"))


def safe_id(raw: str | UUID | None) -> UUID | None:
    try:
        return UUID(str(raw)) if raw else None
    except (ValueError, TypeError):
        return None


@contextmanager
def traced(value: str | UUID | None):
    token = trace.set(safe_id(value))
    try:
        yield
    finally:
        trace.reset(token)


def emit(event: str, **fields) -> None:
    # Only call with named machine fields, never request payloads or exception messages.
    fields = {name: value for name, value in fields.items() if value is not None}
    logger.info(json.dumps({"ts": datetime.now(UTC).isoformat(), "event": event,
                            **({"trace_id": trace.get()} if trace.get() else {}), **fields}, default=str))
