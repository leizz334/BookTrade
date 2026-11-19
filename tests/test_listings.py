import asyncio
from contextlib import asynccontextmanager
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from src.auth import routes
from src.db.main import async_engine

from test_authorization import API, book_resources, sign_in


LISTINGS = f"{API}/listings"


@asynccontextmanager
async def listing_book(owner):
    async with book_resources(owner) as records:
        try:
            yield records["book"]
        finally:
            async with async_engine.begin() as connection:
                if (await connection.execute(text("SELECT to_regclass('public.listings')"))).scalar_one():
                    await connection.execute(
                        text("DELETE FROM listings WHERE book_uid=:book"), records
                    )


async def create_listing(client, headers, book, **fields):
    return await client.post(
        f"{LISTINGS}/", headers=headers, json={"book_uid": str(book), "price_cents": 1299, **fields}
    )


def test_price_schema_accepts_positive_integer_cents_and_rejects_coercion():
    from src.listings.schemas import ListingCreateModel, ListingPriceModel

    book = uuid4()
    assert ListingCreateModel(book_uid=book, price_cents=1).price_cents == 1
    assert ListingPriceModel(price_cents=2_147_483_647).price_cents == 2_147_483_647
    for invalid in (0, -1, True, 1.5, "10", 2_147_483_648):
        with pytest.raises(ValidationError):
            ListingCreateModel(book_uid=book, price_cents=invalid)
        with pytest.raises(ValidationError):
            ListingPriceModel(price_cents=invalid)


def test_listing_lifecycle_preserves_deactivated_rows_and_only_shows_own_list(
    run_api, identity, monkeypatch,
):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        book_owner, owner_headers = await sign_in(client, identity())
        seller, seller_headers = await sign_in(client, identity("b"))
        _, admin_headers = await sign_in(client, identity("c"), role="admin")
        async with listing_book(book_owner) as book:
            first = await create_listing(client, owner_headers, book)
            second = await create_listing(client, seller_headers, book)
            assert (first.status_code, second.status_code) == (201, 201)
            listing = second.json()
            uid = listing["uid"]
            assert (listing["book_uid"], listing["seller_uid"], listing["status"]) == (
                str(book), str(seller), "ACTIVE",
            )
            path = f"{LISTINGS}/{uid}"
            detail = await client.get(path)
            assert detail.status_code == 200 and detail.json() == listing
            assert (await client.get(f"{LISTINGS}/me")).status_code == 401
            mine = await client.get(f"{LISTINGS}/me", headers=seller_headers, params={"page_size": 1})
            assert mine.status_code == 200
            assert mine.json() == {"items": [listing], "page": 1, "page_size": 1, "has_next": False}
            assert (await client.get(f"{LISTINGS}/me", headers=seller_headers, params={"page_size": 101})).status_code == 422

            assert (await client.patch(path, json={"price_cents": 1450})).status_code == 401
            assert (await client.patch(path, headers=owner_headers, json={"price_cents": 1450})).status_code == 403
            assert (await client.post(f"{path}/deactivate", headers=owner_headers)).status_code == 403
            assert (await client.get(path)).json() == listing
            for headers, price in ((seller_headers, 1499), (admin_headers, 1599), (admin_headers, 1599)):
                priced = await client.patch(path, headers=headers, json={"price_cents": price})
                assert priced.status_code == 200 and priced.json()["price_cents"] == price

            removed = await client.post(f"{path}/deactivate", headers=seller_headers)
            assert removed.status_code == 200 and removed.json()["status"] == "INACTIVE"
            retry = await client.post(f"{path}/deactivate", headers=admin_headers)
            assert retry.status_code == 200 and retry.json() == removed.json()
            hidden = await client.get(path)
            assert hidden.status_code == 404 and hidden.json()["error_code"] == "listing_not_found"
            assert (await client.get(f"{LISTINGS}/me", headers=seller_headers)).json()["items"] == [removed.json()]
            assert (await client.get(f"{LISTINGS}/{first.json()['uid']}")).status_code == 200

            relisted = await create_listing(client, seller_headers, book)
            assert relisted.status_code == 201 and relisted.json()["uid"] != uid
            first_page = await client.get(f"{LISTINGS}/me", headers=seller_headers, params={"page_size": 1})
            second_page = await client.get(
                f"{LISTINGS}/me", headers=seller_headers, params={"page": 2, "page_size": 1}
            )
            assert first_page.json() == {
                "items": [relisted.json()], "page": 1, "page_size": 1, "has_next": True,
            }
            assert second_page.json() == {
                "items": [removed.json()], "page": 2, "page_size": 1, "has_next": False,
            }
            blocked = await client.delete(f"{API}/books/{book}", headers=owner_headers)
            assert blocked.status_code == 409 and blocked.json()["error_code"] == "book_has_listings"
            assert (await client.get(f"{API}/books/{book}")).status_code == 200

    run_api(scenario)


def test_listing_rejects_invalid_fields_missing_book_and_concurrent_duplicate(
    run_api, identity, monkeypatch,
):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        owner, headers = await sign_in(client, identity())
        _, disallowed = await sign_in(client, identity("b"), role="suspended")
        async with listing_book(owner) as book:
            assert (await create_listing(client, {}, book)).status_code == 401
            assert (await create_listing(client, disallowed, book)).status_code == 403
            for fields in (
                {"price_cents": 0}, {"price_cents": "10"}, {"price_cents": 1.5},
                {"seller_uid": str(uuid4())}, {"status": "INACTIVE"}, {"book_uid": "bad"},
            ):
                assert (await create_listing(client, headers, book, **fields)).status_code == 422
            missing = await create_listing(client, headers, uuid4())
            assert missing.status_code == 404 and missing.json()["error_code"] == "book_not_found"

            responses = await asyncio.gather(
                create_listing(client, headers, book), create_listing(client, headers, book)
            )
            assert sorted(response.status_code for response in responses) == [201, 409]
            conflict = next(response for response in responses if response.status_code == 409)
            assert conflict.json()["error_code"] == "listing_already_active"
            assert len((await client.get(f"{LISTINGS}/me", headers=headers)).json()["items"]) == 1
            uid = next(response.json()["uid"] for response in responses if response.status_code == 201)
            assert (await client.patch(f"{LISTINGS}/{uid}", headers=headers, json={"price_cents": -1})).status_code == 422
            assert (await client.get(f"{LISTINGS}/bad")).status_code == 422
            assert (await client.get(f"{LISTINGS}/{uuid4()}")).status_code == 404
            assert (await client.patch(f"{LISTINGS}/{uuid4()}", headers=headers, json={"price_cents": 1})).status_code == 404
            assert (await client.post(f"{LISTINGS}/{uuid4()}/deactivate", headers=headers)).status_code == 404

    run_api(scenario)


def test_postgresql_rejects_invalid_listing_price_status_and_foreign_keys(
    run_api, identity, monkeypatch,
):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        owner, headers = await sign_in(client, identity())
        async with listing_book(owner) as book:
            created = await create_listing(client, headers, book)
            assert created.status_code == 201
            params = {"uid": UUID(created.json()["uid"]), "missing": uuid4()}
            async with async_engine.begin() as connection:
                for field, value, constraint in (
                    ("price_cents", "0", "ck_listings_price_positive"),
                    ("status", "'UNKNOWN'", "ck_listings_status"),
                    ("book_uid", ":missing", "fk_listings_book"),
                    ("seller_uid", ":missing", "fk_listings_seller"),
                ):
                    with pytest.raises(IntegrityError) as rejected:
                        async with connection.begin_nested():
                            await connection.execute(
                                text(f"UPDATE listings SET {field}={value} WHERE uid=:uid"), params
                            )
                    assert rejected.value.orig.__cause__.constraint_name == constraint
                row = await connection.execute(
                    text("SELECT price_cents, status, book_uid, seller_uid FROM listings WHERE uid=:uid"),
                    params,
                )
                assert tuple(row.one()) == (1299, "ACTIVE", book, owner)

    run_api(scenario)
