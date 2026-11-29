from datetime import datetime

from pydantic import BaseModel

from src.books.schemas import Book


class FavoriteItem(BaseModel):
    book: Book
    favorited_at: datetime


class FavoritePage(BaseModel):
    items: list[FavoriteItem]
    page: int
    page_size: int
    has_next: bool
