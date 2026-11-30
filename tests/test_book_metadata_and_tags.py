from uuid import uuid4

import pytest
from pydantic import ValidationError
from sqlalchemy import text

from src.auth import routes
from src.books.schemas import BookCreateModel, BookUpdateModel
from src.db.main import async_engine
from src.listings.schemas import ListingCreateModel

from test_authorization import API, sign_in
from test_book_crud import BOOK
from test_listings import LISTINGS, create_listing


def test_optional_book_and_listing_metadata_validation():
    created = BookCreateModel(
        **BOOK,
        isbn="978-7-115-54608-1",
        description="A concise original summary.",
        cover_url="/covers/9787115546081.svg",
    )
    assert created.isbn == "9787115546081"
    assert BookCreateModel(**BOOK, isbn="0-306-40615-2").isbn == "0306406152"
    unknown = BookCreateModel(**{**BOOK, "page_count": None}, published_date_precision="year")
    assert unknown.page_count is None and unknown.published_date_precision == "year"
    with pytest.raises(ValidationError):
        BookCreateModel(**BOOK, published_date_precision="approximate")
    assert created.cover_url == "/covers/9787115546081.svg"
    assert ListingCreateModel(book_uid=uuid4(), price_cents=1990, stock=2, condition="九五新").condition == "九五新"

    for bad_isbn in ("123", "978-invalid-isbn", "978123456789A", "9787115546080", "0306406153"):
        with pytest.raises(ValidationError):
            BookCreateModel(**BOOK, isbn=bad_isbn)
    for bad_cover in ("javascript:alert(1)", "data:text/html,<script>", "ftp://example.com/a.jpg", "https://a b.jpg"):
        with pytest.raises(ValidationError):
            BookUpdateModel(cover_url=bad_cover)
    with pytest.raises(ValidationError):
        ListingCreateModel(book_uid=uuid4(), price_cents=100, condition="   ")


def test_isbn_uniqueness_public_tags_and_condition_filtering(run_api, identity, monkeypatch):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        owner, owner_headers = await sign_in(client, identity())
        _, admin_headers = await sign_in(client, identity("b"), role="admin")
        _, seller_headers = await sign_in(client, identity("c"))
        tag_name = f"分类-{uuid4().hex[:6]}"
        digits = "9787" + str(int(uuid4().hex[:9], 16) % 10**8).zfill(8)
        isbn = digits + str(-sum(int(c) * (1 if i % 2 == 0 else 3) for i, c in enumerate(digits)) % 10)
        book_uid = None
        tag_uid = None
        try:
            tag_resp = await client.post(f"{API}/tags/", headers=admin_headers, json={"name": tag_name})
            assert tag_resp.status_code == 201
            tag_uid = tag_resp.json()["uid"]

            create_payload = {
                **BOOK,
                "isbn": isbn,
                "page_count": None,
                "published_date_precision": "year",
                "description": "Original technical book overview.",
                "cover_url": f"https://covers.openlibrary.org/b/isbn/{isbn}-L.jpg",
            }
            created = await client.post(f"{API}/books/", headers=owner_headers, json=create_payload)
            assert created.status_code == 201, created.text
            book_uid = created.json()["uid"]
            assert created.json()["isbn"] == isbn
            assert created.json()["page_count"] is None
            assert created.json()["published_date_precision"] == "year"

            dup = await client.post(f"{API}/books/", headers=owner_headers, json=create_payload)
            assert dup.status_code == 409
            assert dup.json()["error_code"] == "book_exists"

            link = await client.post(
                f"{API}/tags/book/{book_uid}/tags", headers=owner_headers, json={"tags": [{"name": tag_name}]}
            )
            assert link.status_code == 200

            public_tags = await client.get(f"{API}/books/tags")
            assert public_tags.status_code == 200
            assert any(item["uid"] == tag_uid and item["name"] == tag_name for item in public_tags.json())

            by_tag = await client.get(f"{API}/books/", params={"tag": tag_name.upper()})
            assert by_tag.status_code == 200
            assert [item["uid"] for item in by_tag.json()["items"]] == [book_uid]

            by_isbn = await client.get(f"{API}/books/", params={"q": isbn})
            assert by_isbn.status_code == 200
            assert [item["uid"] for item in by_isbn.json()["items"]] == [book_uid]

            listing = await create_listing(client, seller_headers, book_uid, stock=3, condition="九成新")
            assert listing.status_code == 201, listing.text
            assert listing.json()["condition"] == "九成新"

            market = await client.get(f"{LISTINGS}/", params={"q": isbn})
            assert market.status_code == 200
            assert market.json()["items"][0]["condition"] == "九成新"
            assert market.json()["items"][0]["book"]["isbn"] == isbn
        finally:
            async with async_engine.begin() as conn:
                if book_uid is not None:
                    await conn.execute(text("DELETE FROM listings WHERE book_uid=:uid"), {"uid": book_uid})
                    await conn.execute(text("DELETE FROM books WHERE uid=:uid"), {"uid": book_uid})
                if tag_uid is not None:
                    await conn.execute(text("DELETE FROM tags WHERE uid=:uid"), {"uid": tag_uid})

    run_api(scenario)
