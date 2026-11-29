import asyncio
from uuid import UUID

from asgiref.sync import async_to_sync
from celery import Celery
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
    print("Email sent")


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
        finally:
            await engine.dispose()

    asyncio.run(execute())
