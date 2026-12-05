"""Auth Service Celery tasks (verification emails, generic admin mail, security sync Outbox, worker probe)."""

from __future__ import annotations

import asyncio
import logging
import os
from time import perf_counter
from uuid import UUID

from asgiref.sync import async_to_sync
from celery import Celery
from celery.signals import after_setup_logger, task_postrun, task_prerun, worker_ready
from prometheus_client import CollectorRegistry, Histogram, multiprocess, start_http_server
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from bt_common.telemetry import emit, safe_uuid, trace_id_var

from .config import get_settings
from .mail import create_message, get_mail
from .outbox import Claim, consume_external

AUTH_OUTBOX_TASK = "booktrade.auth.outbox.consume"
AUTH_SEND_MAIL_TASK = "booktrade.auth.send_email"
AUTH_PROBE_TASK = "booktrade.auth.worker.probe"

AUTH_TASKS = Histogram("bt3_auth_celery_task_seconds", "Auth Celery execution duration", ("task", "outcome"))


def _build_celery() -> Celery:
    s = get_settings()
    app = Celery("booktrade_auth")
    prefix = f"{s.REDIS_KEY_PREFIX}auth-celery:"
    app.conf.update(
        broker_url=s.REDIS_URL,
        result_backend=s.REDIS_URL,
        broker_transport_options={"global_keyprefix": prefix},
        result_backend_transport_options={"global_keyprefix": prefix},
        broker_connection_retry_on_startup=True,
        task_default_queue="auth_default",
    )
    return app


c_app = _build_celery()


@c_app.task(name=AUTH_SEND_MAIL_TASK, ignore_result=True)
def send_email(recipients: list[str], subject: str, body: str) -> None:
    message = create_message(recipients=recipients, subject=subject, body=body)
    async_to_sync(get_mail().send_message)(message)
    emit("mail.sent", service="auth")


@c_app.task(name=AUTH_OUTBOX_TASK, ignore_result=True, acks_late=True, reject_on_worker_lost=True)
def consume_outbox(event_id: str, claim_token: str) -> None:
    async def execute() -> None:
        settings = get_settings()
        engine = create_async_engine(settings.DATABASE_URL, hide_parameters=True, poolclass=NullPool)
        try:
            sessions = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
            await consume_external(sessions, Claim(UUID(event_id), UUID(claim_token)))
            emit("auth.outbox.processed", service="auth", event_id=event_id, task_id=consume_outbox.request.id)
        finally:
            await engine.dispose()

    asyncio.run(execute())


@c_app.task(name=AUTH_PROBE_TASK, ignore_result=True, acks_late=True)
def consumption_probe(nonce: str) -> None:
    from redis import Redis

    s = get_settings()
    uid = UUID(nonce)
    with Redis.from_url(s.REDIS_URL, socket_connect_timeout=1, socket_timeout=1) as broker:
        broker.set(f"{s.REDIS_KEY_PREFIX}auth:worker:probe:{uid}", "ack", ex=60)


@after_setup_logger.connect
def suppress_task_args(**_) -> None:
    logging.getLogger("celery.app.trace").disabled = True


@worker_ready.connect
def export_worker_metrics(**_) -> None:
    s = get_settings()
    if s.METRICS_PORT:
        if os.getenv("PROMETHEUS_MULTIPROC_DIR"):
            registry = CollectorRegistry()
            multiprocess.MultiProcessCollector(registry)
            start_http_server(s.METRICS_PORT, registry=registry)
        else:
            start_http_server(s.METRICS_PORT)


@task_prerun.connect
def start_task(task=None, **_) -> None:
    task.request.telemetry_start = perf_counter()
    task.request.telemetry_token = trace_id_var.set(safe_uuid((task.request.headers or {}).get("booktrade_trace")))


@task_postrun.connect
def finish_task(task=None, task_id=None, state=None, **_) -> None:
    started = getattr(task.request, "telemetry_start", None)
    if started is None:
        return
    allowed = {AUTH_OUTBOX_TASK, AUTH_SEND_MAIL_TASK, AUTH_PROBE_TASK}
    name = task.name if task.name in allowed else "other"
    outcome = "success" if state == "SUCCESS" else "failure"
    AUTH_TASKS.labels(name, outcome).observe(perf_counter() - started)
    emit("celery.task", service="auth", task_id=safe_uuid(task_id), task=name, outcome=outcome)
    trace_id_var.reset(task.request.telemetry_token)
