from datetime import date, datetime
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError
from sqlalchemy import text

from src.auth import routes
from src.books.schemas import BookCreateModel, BookUpdateModel
from src.db.main import async_engine

from test_authorization import API, book_resources, sign_in, snapshot

BOOK = {
    "title": "  Community Book ",
    "author": "Author",
    "publisher": "Publisher",
    "published_date": "2024-01-01",
    "page_count": 120,
    "language": "en",
}


def test_book_contract_validates_and_omits_unset_fields():
    create = BookCreateModel(**BOOK)
    assert create.title == "Community Book" and create.published_date == date(2024, 1, 1)
    assert BookUpdateModel(title="Edited").model_dump(exclude_unset=True) == {"title": "Edited"}
    for fields in ({}, {"title": None}, {"title": "  "}, {"page_count": 0}, {"published_date": "2024-02-31"}, {"unknown": "value"}):
        with pytest.raises(ValidationError):
            BookUpdateModel(**fields)


def test_book_create_patch_detail_and_errors(run_api, identity, monkeypatch):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        owner, headers = await sign_in(client, identity())
        try:
            assert (await client.post(f"{API}/books/", json=BOOK)).status_code == 401
            assert (await client.post(f"{API}/books/", headers=headers, json={**BOOK, "page_count": 0})).status_code == 422
            created = await client.post(f"{API}/books/", headers=headers, json=BOOK)
            assert created.status_code == 201, created.text
            book = created.json()
            uid = UUID(book["uid"])
            target = f"{API}/books/{uid}"
            assert book["title"] == "Community Book"
            result = await client.patch(target, headers=headers, json={"title": "Changed", "published_date": "2024-02-02"})
            assert result.status_code == 200, result.text
            updated = result.json()
            assert updated["author"] == BOOK["author"] and updated["page_count"] == BOOK["page_count"]
            assert updated["created_at"] == book["created_at"]
            assert datetime.fromisoformat(updated["update_at"]) > datetime.fromisoformat(book["update_at"])
            assert (await client.patch(target, headers=headers, json={"page_count": None})).status_code == 422
            detail = (await client.get(target, headers=headers)).json()
            assert detail["title"] == "Changed" and detail["published_date"] == "2024-02-02"
            assert detail["reviews"] == detail["tags"] == []
            for method, payload in (("GET", None), ("PATCH", {"title": "Missing"}), ("DELETE", None)):
                assert (await client.request(method, f"{API}/books/{uuid4()}", headers=headers, json=payload)).status_code == 404
            assert (await client.get(f"{API}/books/not-a-uuid", headers=headers)).status_code == 422
            async with async_engine.connect() as connection:
                row = (await connection.execute(text("SELECT user_uid, page_count, title FROM books WHERE uid=:uid"), {"uid": uid})).one()
                assert tuple(row) == (owner, BOOK["page_count"], "Changed")
        finally:
            async with async_engine.begin() as connection:
                await connection.execute(text("DELETE FROM books WHERE user_uid=:uid"), {"uid": owner})

    run_api(scenario)


def test_deleting_book_removes_reviews_and_links_but_preserves_shared_tag(run_api, identity, monkeypatch):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        owner, headers = await sign_in(client, identity())
        async with book_resources(owner) as records:
            second = uuid4()
            linked = {**records, "second": second}
            async with async_engine.begin() as connection:
                await connection.execute(text("""
                    INSERT INTO books (uid,user_uid,title,author,publisher,published_date,page_count,language)
                    VALUES (:second,:owner,'Another book','Author','Publisher',CURRENT_DATE,2,'en')
                """), linked)
                await connection.execute(text("INSERT INTO booktag (book_id,tag_id) VALUES (:book,:tag),(:second,:tag)"), linked)
            try:
                result = await client.delete(f"{API}/books/{records['book']}", headers=headers)
                assert result.status_code == 204 and not result.content
                assert await snapshot(records) == (None, None, 0, records["name"], None)
                async with async_engine.connect() as connection:
                    retained = (await connection.execute(text("SELECT count(*) FROM booktag WHERE book_id=:second AND tag_id=:tag"), linked)).scalar_one()
                    assert retained == 1
            finally:
                async with async_engine.begin() as connection:
                    await connection.execute(text("DELETE FROM booktag WHERE book_id=:second"), linked)
                    await connection.execute(text("DELETE FROM books WHERE uid=:second"), linked)

    run_api(scenario)
