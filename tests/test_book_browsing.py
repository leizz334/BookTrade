import asyncio
from datetime import date
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

from sqlalchemy import text

from src.auth import routes
from src.books.schemas import BookBrowseQuery
from src.books.service import BookService
from src.db.main import async_engine

from test_authorization import API, sign_in


def test_browse_query_uses_one_based_page_offsets():
    assert BookBrowseQuery().offset == 0
    assert BookBrowseQuery(page=3, page_size=12).offset == 24


def test_public_browse_has_stable_pages_and_filters(run_api, identity, monkeypatch):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        owner, headers = await sign_in(client, identity())
        marker = f"catalog-{uuid4().hex}"
        books = sorted((uuid4() for _ in range(4)), reverse=True)
        try:
            async with async_engine.begin() as connection:
                for uid, title, author, language in zip(
                    books, [marker + " A", marker + " B", marker + " C", marker + " %"],
                    ["Alice", "Alice", "Alice", "Bob"], ["en", "en", "en", "es"], strict=True
                ):
                    await connection.execute(text("""
                        INSERT INTO books (uid, user_uid, title, author, publisher, published_date, page_count, language, created_at, update_at)
                        VALUES (:uid, :owner, :title, :author, 'Test', CURRENT_DATE, 100,:language, TIMESTAMP '2020-01-01', TIMESTAMP '2020-01-01')
                    """), {"uid": uid, "owner": owner, "title": title, "author": author, "language": language})
            query = {"q": marker.upper(), "language": "EN", "author": "alice", "page_size": 2}
            first = await client.get(f"{API}/books/", params=query)
            assert first.status_code == 200, first.text
            payload = first.json()
            assert (payload["page"], payload["page_size"], payload["has_next"]) == (1, 2, True)
            assert [item["uid"] for item in payload["items"]] == [str(uid) for uid in books[:2]]
            assert "user_uid" not in payload["items"][0]
            second = (await client.get(f"{API}/books/", params={**query,"page": 2})).json()
            assert [item["uid"] for item in second["items"]] == [str(books[2])]
            assert not second["has_next"]
            empty = (await client.get(f"{API}/books/", params={**query,"page": 3})).json()
            assert empty == {"items": [], "page": 3, "page_size": 2, "has_next": False}
            literal = (await client.get(f"{API}/books/", params={"q": marker + " %"})).json()
            assert [item["uid"] for item in literal["items"]] == [str(books[3])]
            subset = await client.get(f"{API}/books/user/{owner}", headers=headers, params=query)
            assert subset.status_code == 200 and subset.json() == payload
            detail = await client.get(f"{API}/books/{books[0]}")
            assert detail.status_code == 200
            assert detail.json()["reviews"] == detail.json()["tags"] == []
            assert (await client.get(f"{API}/books/{uuid4()}")).status_code == 404
            assert (await client.get(f"{API}/books/{books[0]}", headers=headers)).json() == detail.json()
        finally:
            async with async_engine.begin() as connection:
                for uid in books:
                    await connection.execute(text("DELETE FROM books WHERE uid=:uid"), {"uid": uid})

    run_api(scenario)


def test_browse_rejects_invalid_pagination_and_filters(run_api):
    async def scenario(client):
        for query in (
            {"page": 0}, {"page": 10001}, {"page_size": 0}, {"page_size": 101}, {"q": "  "},
            {"q": "a\x00b"}, {"author": "a\x00b"}, {"language": "a\x00b"},
        ):
            response = await client.get(f"{API}/books/", params=query)
            assert response.status_code == 422, response.text

    run_api(scenario)



def test_browse_does_not_advertise_pages_past_maximum():
    book = {
        "uid": uuid4(), "title": "Book", "author": "Author", "publisher": "Publisher",
        "published_date": date(2024, 1, 1), "page_count": 10, "language": "en",
        "created_at": None, "update_at": None,
    }
    rows = Mock()
    rows.all.return_value = [book, {**book, "uid": uuid4()}]
    session = Mock(exec=AsyncMock(return_value=rows))
    service = BookService()
    before_limit = asyncio.run(service.get_page(BookBrowseQuery(page=9_999, page_size=1), session))
    assert before_limit.has_next is True
    last_page = asyncio.run(service.get_page(BookBrowseQuery(page=10_000, page_size=1), session))
    assert len(last_page.items) == 1 and last_page.has_next is False
