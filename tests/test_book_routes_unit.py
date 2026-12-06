"""Unit tests for monolith book routes (migrated and consolidated from legacy src/tests/)."""

from __future__ import annotations

import os
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

from fastapi.testclient import TestClient
import pytest

pytestmark = pytest.mark.skipif(
    not os.environ.get("DATABASE_URL") and not os.path.exists(".env"),
    reason="Monolith route unit tests require monolith .env or DATABASE_URL",
)


@pytest.fixture
def actor():
    from src.db.models import User

    return User(uid=uuid4(), role="user", is_verified=True)


@pytest.fixture
def fake_session():
    return Mock(rollback=AsyncMock())


@pytest.fixture
def fake_book_service(monkeypatch):
    from src.books import routes
    from src.books.service import BookService

    service = Mock(spec=BookService)
    monkeypatch.setattr(routes, "book_service", service)
    return service


@pytest.fixture
def test_client(actor, fake_session, fake_book_service, monkeypatch):
    from src import app
    from src.auth.dependencies import get_current_user
    from src.books import routes
    from src.config import Config
    from src.db.main import get_session

    async def load_without_cache(uid, load):
        return await load()

    monkeypatch.setattr(routes.book_detail_cache, "get_or_load", load_without_cache)
    monkeypatch.setattr(routes, "record_view", AsyncMock(return_value=False))
    monkeypatch.setattr(Config, "BOOK_UV_ENABLED", False)
    monkeypatch.setitem(app.dependency_overrides, get_session, lambda: fake_session)
    monkeypatch.setitem(app.dependency_overrides, get_current_user, lambda: actor)
    with TestClient(app, base_url="http://localhost") as client:
        yield client


@pytest.fixture
def test_book():
    return {
        "uid": str(uuid4()),
        "title": "Test Title",
        "author": "Test Author",
        "publisher": "Test Publications",
        "published_date": "2024-12-10",
        "language": "English",
        "page_count": 215,
        "published_date_precision": "day",
        "isbn": None,
        "description": None,
        "cover_url": None,
        "created_at": None,
        "update_at": None,
    }


BOOKS = "/api/v1/books"


def test_get_all_books(test_client, fake_book_service, fake_session, test_book):
    from src.books.schemas import BookBrowseQuery

    expected = {"items": [test_book], "page": 1, "page_size": 20, "has_next": False}
    fake_book_service.get_page.return_value = expected
    response = test_client.get(f"{BOOKS}/")
    assert response.status_code == 200 and response.json() == expected
    fake_book_service.get_page.assert_awaited_once_with(BookBrowseQuery(), fake_session)


def test_create_book(test_client, fake_book_service, fake_session, actor, test_book):
    from src.books.schemas import BookCreateModel

    data = {k: v for k, v in test_book.items() if k in BookCreateModel.model_fields}
    fake_book_service.create_book.return_value = test_book
    response = test_client.post(f"{BOOKS}/", json=data)
    assert response.status_code == 201 and response.json() == test_book
    fake_book_service.create_book.assert_awaited_once_with(BookCreateModel(**data), actor.uid, fake_session)


def test_get_book_by_uid(test_client, fake_book_service, test_book):
    expected = {**test_book, "reviews": [], "tags": []}
    fake_book_service.load_detail.return_value = expected
    response = test_client.get(f"{BOOKS}/{test_book['uid']}")
    assert response.status_code == 200 and response.json() == expected
    fake_book_service.load_detail.assert_awaited_once_with(UUID(test_book["uid"]))


def test_update_book_by_uid(test_client, fake_book_service, fake_session, actor, test_book):
    from src.books.schemas import BookUpdateModel

    patch = {"title": "New title"}
    expected = {**test_book, **patch}
    fake_book_service.update_book.return_value = expected
    response = test_client.patch(f"{BOOKS}/{test_book['uid']}", json=patch)
    assert response.status_code == 200 and response.json() == expected
    fake_book_service.update_book.assert_awaited_once_with(
        UUID(test_book["uid"]), BookUpdateModel(**patch), fake_session, actor=actor
    )
