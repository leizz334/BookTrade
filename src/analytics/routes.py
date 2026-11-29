from datetime import date, timedelta

from fastapi import APIRouter, Depends, HTTPException, Response

from src.auth.dependencies import RoleChecker

from .schemas import UvEstimate
from .uv import RETENTION_DAYS, estimate, today_utc

analytics_router = APIRouter(dependencies=[Depends(RoleChecker(["admin"]))])


@analytics_router.get("/uv", response_model=UvEstimate)
async def book_uv(response: Response, day: date | None = None):
    current = today_utc()
    day = day or current
    if not current - timedelta(days=RETENTION_DAYS) <= day <= current:
        raise HTTPException(422, "Day is outside the available UTC window")
    count = await estimate(day)
    response.headers["Cache-Control"] = "no-store"
    return UvEstimate(day=day, available=count is not None, estimate=count)
