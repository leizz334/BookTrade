from typing import Annotated

from fastapi import APIRouter, Depends, Header, Response, status
from sqlmodel.ext.asyncio.session import AsyncSession

from src.auth.dependencies import RoleChecker, get_current_user
from src.db.main import get_session
from src.db.models import User

from .schemas import OrderCreateModel, OrderModel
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
