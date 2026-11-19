from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header, Query, Response, status
from sqlmodel.ext.asyncio.session import AsyncSession

from src.auth.dependencies import RoleChecker, get_current_user
from src.db.main import get_session
from src.db.models import User

from .schemas import MAX_ORDER_PAGE, OrderCreateModel, OrderModel, OrderPage
from .service import OrderService


order_router = APIRouter()
order_service = OrderService()
buyer_roles = Depends(RoleChecker(["user", "admin"]))
Session = Annotated[AsyncSession, Depends(get_session)]
Actor = Annotated[User, Depends(get_current_user)]
IdempotencyKey = Annotated[
    str, Header(alias="Idempotency-Key", min_length=1, max_length=128, pattern=r"^[\x21-\x7e]+$")
]


@order_router.post(
    "/", response_model=OrderModel, status_code=status.HTTP_201_CREATED,
    responses={200: {"model": OrderModel, "description": "Replay of an existing order"}},
    dependencies=[buyer_roles],
)
async def create_order(
    data: OrderCreateModel, key: IdempotencyKey, response: Response, session: Session, actor: Actor,
) -> OrderModel:
    order, created = await order_service.create_order(data, key, session, actor=actor)
    if not created:
        response.status_code = status.HTTP_200_OK
    return order


@order_router.get("/me", response_model=OrderPage, dependencies=[buyer_roles])
async def get_my_orders(
    session: Session,
    actor: Actor,
    page: Annotated[int, Query(ge=1, le=MAX_ORDER_PAGE)] = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
) -> OrderPage:
    return await order_service.get_buyer_orders(actor.uid, page, page_size, session)


@order_router.get("/{order_uid}", response_model=OrderModel, dependencies=[buyer_roles])
async def get_order(order_uid: UUID, session: Session, actor: Actor) -> OrderModel:
    return await order_service.get_order(order_uid, session, actor=actor)


@order_router.post("/{order_uid}/cancel", response_model=OrderModel, dependencies=[buyer_roles])
async def cancel_order(order_uid: UUID, session: Session, actor: Actor) -> OrderModel:
    return await order_service.cancel_order(order_uid, session, actor=actor)
