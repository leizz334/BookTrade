from unittest.mock import AsyncMock, Mock
from uuid import uuid4

from fastapi.testclient import TestClient
import pytest

from src import app
from src.auth.dependencies import get_current_user
from src.books import routes
from src.books.service import BookService
from src.config import Config
from src.db.main import get_session
from src.db.models import User


@pytest.fixture
def actor():
    return User(uid=uuid4(), role="user", is_verified=True)


@pytest.fixture
def fake_session():
    return Mock(rollback=AsyncMock())


@pytest.fixture
def fake_book_service(monkeypatch):
    service = Mock(spec=BookService)
    monkeypatch.setattr(routes, "book_service", service)
    return service


@pytest.fixture
def test_client(actor, fake_session, fake_book_service, monkeypatch):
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
        "uid": str(uuid4()), "title": "Test Title", "author": "Test Author",
        "publisher": "Test Publications", "published_date": "2024-12-10",
        "language": "English", "page_count": 215, "published_date_precision": "day",
        "isbn": None, "description": None, "cover_url": None,
        "created_at": None, "update_at": None,
    }
