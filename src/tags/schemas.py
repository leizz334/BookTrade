from datetime import datetime
from typing import Annotated
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, StringConstraints

TagName = Annotated[
    str, StringConstraints(strip_whitespace=True, min_length=1, max_length=100, pattern=r"^[^\x00]+$")
]


class TagModel(BaseModel):
    uid: UUID
    name: str
    created_at: datetime | None


class TagCreateModel(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: TagName


class TagAddModel(BaseModel):
    model_config = ConfigDict(extra="forbid")

    tags: Annotated[list[TagCreateModel], Field(min_length=1, max_length=50)]
