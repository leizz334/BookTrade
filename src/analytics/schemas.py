from datetime import date

from pydantic import BaseModel


class UvEstimate(BaseModel):
    day: date
    available: bool
    estimate: int | None
