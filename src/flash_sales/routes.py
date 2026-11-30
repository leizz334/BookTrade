from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Response
from redis.exceptions import RedisError
from sqlmodel.ext.asyncio.session import AsyncSession

from src.auth.dependencies import RoleChecker, get_current_user
from src.db.main import get_session
from src.db.models import User
from src.orders.routes import IdempotencyKey, order_service
from src.orders.schemas import PaymentReceipt, SimulatedPaymentModel
from src.observability.telemetry import emit

from .admission import activate, submit, submit_pg
from .maintenance import audit, maintain
from .results import lookup
from .runtime import FlashUnavailable, isolated_mode, redis_client
from .schemas import FlashActivityCreate, FlashActivityPage, FlashActivityPublicView, FlashActivityView, FlashCapabilities, FlashPurchase, FlashResult
from .service import ActivityConflict, ActivityNotFound, FlashSaleService, operation_uid

flash_router = APIRouter()
service = FlashSaleService()
Session = Annotated[AsyncSession, Depends(get_session)]
Actor = Annotated[User, Depends(get_current_user)]
roles = Depends(RoleChecker(["user", "admin"]))
Generation = Annotated[int, Header(alias="X-Flash-Generation", ge=1)]


def require_test_mode() -> None:
    if not isolated_mode():
        raise HTTPException(404, "Flash admission is disabled")


@flash_router.post("/", response_model=FlashActivityView, status_code=201, dependencies=[roles])
async def create_activity(data: FlashActivityCreate, session: Session, actor: Actor):
    require_test_mode()
    try:
        return await service.create(data, session, actor=actor)
    except ActivityConflict:
        raise HTTPException(409, "Activity window has ended") from None


@flash_router.get("/", response_model=FlashActivityPage)
async def list_activities(
    session: Session,
    response: Response,
    page: Annotated[int, Query(ge=1, le=10_000)] = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
):
    response.headers["Cache-Control"] = "no-store"
    rows = await service.page(session, page, page_size)
    return {"items": rows[:page_size], "has_next": len(rows) > page_size}


@flash_router.get("/capabilities", response_model=FlashCapabilities)
async def capabilities(response: Response):
    response.headers["Cache-Control"] = "no-store"
    return FlashCapabilities(test_purchases=isolated_mode())


@flash_router.post("/orders/{order_uid}/simulate-payment", response_model=PaymentReceipt, dependencies=[roles])
async def simulate_flash_payment(order_uid: UUID, session: Session, actor: Actor):
    require_test_mode()
    order = await order_service.get_order(order_uid, session, actor=actor)
    if order.buyer_uid != actor.uid or order.flash_activity_uid is None:
        raise HTTPException(404, "Flash order not available to this buyer")
    return await order_service.confirm_payment(SimulatedPaymentModel(
        order_uid=order.uid, txn_id=f"flash-demo-{order.uid}", amount_cents=order.item.total_cents,
    ), session)


@flash_router.get("/{activity_uid}", response_model=FlashActivityPublicView)
async def get_activity(activity_uid: UUID, session: Session, response: Response):
    response.headers["Cache-Control"] = "no-store"
    try:
        return await service.public_get(activity_uid, session)
    except ActivityNotFound:
        raise HTTPException(404, "Activity not found") from None


@flash_router.post("/{activity_uid}/activate", response_model=FlashActivityView, dependencies=[roles])
async def activate_activity(activity_uid: UUID, session: Session, actor: Actor):
    require_test_mode()
    try:
        async with redis_client() as redis:
            return await activate(session, redis, activity_uid, actor)
    except ActivityNotFound:
        raise HTTPException(404, "Activity not found") from None
    except ActivityConflict:
        raise HTTPException(409, "Activity cannot be activated") from None
    except (RedisError, FlashUnavailable):
        raise HTTPException(503, "Flash admission unavailable") from None


@flash_router.post(
    "/{activity_uid}/purchase", response_model=FlashResult, status_code=202, dependencies=[roles],
    responses={200: {"model": FlashResult}, 409: {"model": FlashResult}, 503: {"model": FlashResult}},
)
async def purchase_activity(
    activity_uid: UUID, data: FlashPurchase, key: IdempotencyKey, generation: Generation,
    response: Response, session: Session, actor: Actor,
):
    require_test_mode()
    uid = operation_uid(activity_uid, actor.uid, key)
    try:
        async with redis_client() as redis:
            result = await submit(session, redis, activity_uid, actor, key, data, generation)
    except ActivityNotFound:
        raise HTTPException(404, "Activity not found") from None
    except ActivityConflict:
        raise HTTPException(409, "Activity does not accept Redis purchases") from None
    except (RedisError, FlashUnavailable):
        result = FlashResult(request_id=f"{activity_uid}.{uid}", status="UNKNOWN")
    response.status_code = {
        "QUEUED": 202, "SUCCEEDED": 200, "FAILED": 409, "UNKNOWN": 503, "PROCESSING": 503,
    }[result.status]
    emit("flash.admission", flash_request_id=uid, order_id=result.order_uid, outcome=result.status)
    return result


@flash_router.get("/requests/{request_id}", response_model=FlashResult, dependencies=[roles])
async def get_purchase_result(request_id: str, response: Response, session: Session, actor: Actor):
    require_test_mode()
    response.headers["Cache-Control"] = "no-store"
    try:
        activity_uid, uid = (UUID(part) for part in request_id.split("."))
    except ValueError:
        raise HTTPException(422, "Malformed flash request ID") from None
    async with redis_client() as redis:
        return await lookup(session, redis, activity_uid, uid, actor)


async def manage_phase(activity_uid: UUID, session: Session, actor: Actor, *, close: bool, generation: int | None = None):
    require_test_mode()
    try:
        async with redis_client() as redis:
            return await maintain(session, redis, activity_uid, actor, close=close, generation=generation)
    except ActivityNotFound:
        raise HTTPException(404, "Activity not found") from None
    except ActivityConflict:
        raise HTTPException(409, "Activity phase or inventory conflict") from None
    except (RedisError, FlashUnavailable):
        raise HTTPException(503, "Recovery incomplete; retry the same action") from None


@flash_router.post("/{activity_uid}/recover", response_model=FlashActivityView, dependencies=[roles])
async def recover_activity(activity_uid: UUID, session: Session, actor: Actor, generation: Generation):
    return await manage_phase(activity_uid, session, actor, close=False, generation=generation)


@flash_router.post("/{activity_uid}/close", response_model=FlashActivityView, dependencies=[roles])
async def close_activity(activity_uid: UUID, session: Session, actor: Actor):
    return await manage_phase(activity_uid, session, actor, close=True)


@flash_router.get("/{activity_uid}/reconciliation", response_model=dict[str, int], dependencies=[roles])
async def reconcile_activity(activity_uid: UUID, session: Session, actor: Actor):
    require_test_mode()
    try:
        return await audit(session, activity_uid, actor)
    except ActivityNotFound:
        raise HTTPException(404, "Activity not found") from None


@flash_router.post(
    "/{activity_uid}/purchase/pg", response_model=FlashResult, dependencies=[roles],
    responses={409: {"model": FlashResult}},
)
async def purchase_pg_control(
    activity_uid: UUID, data: FlashPurchase, key: IdempotencyKey, generation: Generation,
    response: Response, session: Session, actor: Actor,
):
    require_test_mode()
    try:
        result = await submit_pg(session, activity_uid, actor, key, data, generation)
    except ActivityNotFound:
        raise HTTPException(404, "Activity not found") from None
    except ActivityConflict:
        raise HTTPException(409, "Activity does not accept PG control purchases") from None
    if result.status != "SUCCEEDED":
        response.status_code = 409
    return result
