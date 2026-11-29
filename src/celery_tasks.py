import asyncio
import logging
import os
from time import perf_counter
from uuid import UUID

from asgiref.sync import async_to_sync
from celery import Celery
from celery.signals import after_setup_logger, task_postrun, task_prerun, worker_ready
from prometheus_client import CollectorRegistry, multiprocess, start_http_server
from celery.utils.log import get_task_logger
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool
from sqlmodel.ext.asyncio.session import AsyncSession

from src.auth.notifications import VERIFY_EMAIL, deliver_verification
from src.books.invalidation import INVALIDATE_DETAIL, deliver_invalidation
from src.config import Config
from src.mail import create_message, mail
from src.orders.tasks import scan_expired_orders
from src.flash_sales.inventory import RETURN_FLASH_STOCK
from src.flash_sales.notifications import return_cancelled_stock
from src.observability.telemetry import TASKS, emit, safe_id, trace
from src.outbox.service import OUTBOX_TASK, Claim, consume

c_app = Celery()

c_app.config_from_object("src.config")

EXPIRY_TASK = "booktrade.orders.expire"
logger = get_task_logger(__name__)
c_app.conf.beat_schedule = {
    "expire-unpaid-orders": {
        "task": EXPIRY_TASK,
        "schedule": Config.ORDER_EXPIRY_INTERVAL_SECONDS,
        "options": {"expires": Config.ORDER_EXPIRY_INTERVAL_SECONDS * 3},
    },
}


@c_app.task()
def send_email(recipients: list[str], subject: str, body: str):

    message = create_message(recipients=recipients, subject=subject, body=body)

    async_to_sync(mail.send_message)(message)
    emit("mail.sent")


@c_app.task(name=EXPIRY_TASK, ignore_result=True, acks_late=True, reject_on_worker_lost=True)
def expire_orders(batch_size: int | None = None) -> dict[str, int | float]:
    limit = Config.ORDER_EXPIRY_BATCH_SIZE if batch_size is None else batch_size
    if not 1 <= limit <= 500:
        raise ValueError("Order expiry batch size must be between 1 and 500")
    result = asyncio.run(scan_expired_orders(limit))
    logger.info(
        "Expired orders cancelled=%d max_delay_seconds=%.3f",
        result["cancelled_count"], result["max_delay_seconds"],
    )
    return result


@c_app.task(name=OUTBOX_TASK, ignore_result=True, acks_late=True, reject_on_worker_lost=True)
def consume_outbox(event_id: str, claim_token: str) -> None:
    async def execute():
        # Each Celery invocation owns its asyncio loop; do not share an async pool across loops.
        engine = create_async_engine(Config.DATABASE_URL, hide_parameters=True, poolclass=NullPool)
        try:
            sessions = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
            await consume(
                sessions, Claim(UUID(event_id), UUID(claim_token)),
                external_handlers={
                    VERIFY_EMAIL: deliver_verification, INVALIDATE_DETAIL: deliver_invalidation,
                    RETURN_FLASH_STOCK: return_cancelled_stock,
                },
            )
            emit("outbox.worker_processed", event_id=event_id, task_id=consume_outbox.request.id)
        finally:
            await engine.dispose()

    asyncio.run(execute())


@after_setup_logger.connect
def suppress_task_args(**_):
    # Celery's default error logger can include function arguments (SMTP content).
    logging.getLogger("celery.app.trace").disabled = True


@worker_ready.connect
def export_worker_metrics(**_):
    if Config.METRICS_PORT:
        if os.getenv("PROMETHEUS_MULTIPROC_DIR"):
            registry = CollectorRegistry()
            multiprocess.MultiProcessCollector(registry)
            start_http_server(Config.METRICS_PORT, registry=registry)
        else:
            start_http_server(Config.METRICS_PORT)


@task_prerun.connect
def start_task(task=None, **_):
    task.request.telemetry_start = perf_counter()
    task.request.telemetry_token = trace.set(safe_id((task.request.headers or {}).get("booktrade_trace")))


@task_postrun.connect
def finish_task(task=None, task_id=None, state=None, **_):
    started = getattr(task.request, "telemetry_start", None)
    if started is None:
        return
    allowed = {OUTBOX_TASK, EXPIRY_TASK, send_email.name, "booktrade.worker.probe"}
    name = task.name if task.name in allowed else "other"
    outcome = "success" if state == "SUCCESS" else "failure"
    TASKS.labels(name, outcome).observe(perf_counter() - started)
    emit("celery.task", task_id=safe_id(task_id), task=name, outcome=outcome)
    trace.reset(task.request.telemetry_token)


@c_app.task(name="booktrade.worker.probe", ignore_result=True, acks_late=True)
def consumption_probe(nonce: str) -> None:
    """Acknowledge only after the same default-queue consumer executed this delivery."""
    from redis import Redis

    uid = UUID(nonce)
    with Redis.from_url(Config.REDIS_URL, socket_connect_timeout=1, socket_timeout=1) as broker:
        broker.set(f"{Config.REDIS_KEY_PREFIX}worker:probe:{uid}", "ack", ex=60)
