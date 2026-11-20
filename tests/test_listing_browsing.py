from uuid import uuid4

from sqlalchemy import text

from src.auth import routes
from src.db.main import async_engine

from test_authorization import sign_in
from test_listings import LISTINGS, create_listing, listing_book


def test_public_listings_filter_and_page_active_offers(run_api, identity, monkeypatch):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        book_owner, owner = await sign_in(client, identity())
        _, second = await sign_in(client, identity("b"))
        _, third = await sign_in(client, identity("c"))
        title = "Map 100%_Field " + uuid4().hex[:8]
        async with listing_book(book_owner) as book:
            async with async_engine.begin() as conn:
                await conn.execute(text("UPDATE books SET title=:title WHERE uid=:book"), {"title": title, "book": book})
            offers = [(await create_listing(client, headers, book, price_cents=price, stock=stock)).json()
                      for headers, price, stock in ((owner, 1500, 0), (second, 2100, 3), (third, 1000, 5))]
            assert (await client.post(f"{LISTINGS}/{offers[2]['uid']}/deactivate", headers=third)).status_code == 200
            query = {"book_uid": str(book), "sort": "price_asc", "page_size": 1}
            first = await client.get(f"{LISTINGS}/", params=query)
            assert first.status_code == 200
            page = first.json()
            assert page["has_next"] and page["page"] == 1 and page["page_size"] == 1
            row = page["items"][0]
            assert row["uid"] == offers[0]["uid"] and row["stock"] == 0
            assert row["book"]["uid"] == str(book) and row["book"]["title"] == title
            assert row["seller_username"] == identity()["username"]
            assert set(row) == set(offers[0]) | {"book", "seller_username"}
            second_page = (await client.get(f"{LISTINGS}/", params={**query, "page": 2})).json()
            assert [item["uid"] for item in second_page["items"]] == [offers[1]["uid"]]
            assert not second_page["has_next"]
            filtered = await client.get(f"{LISTINGS}/", params={"q": "100%_field", "in_stock": True, "max_price_cents": 2200})
            assert [item["uid"] for item in filtered.json()["items"]] == [offers[1]["uid"]]
            capped = await client.get(f"{LISTINGS}/", params={"book_uid": str(book), "in_stock": True, "max_price_cents": 2000})
            assert capped.json()["items"] == []
            sold_out = await client.get(f"{LISTINGS}/", params={"book_uid": str(book), "in_stock": False})
            assert [item["uid"] for item in sold_out.json()["items"]] == [offers[0]["uid"]]
            assert (await client.get(f"{LISTINGS}/{offers[2]['uid']}")).status_code == 404
            detail = await client.get(f"{LISTINGS}/{offers[0]['uid']}", params={"include_context": True})
            assert detail.json() == row
            assert (await client.get(f"{LISTINGS}/{offers[0]['uid']}")).json() == offers[0]
            for bad in (
                {"page": 0}, {"page": 10001}, {"page_size": 101},
                {"q": "   "}, {"q": "\x00"}, {"book_uid": "bad"}, {"sort": "unknown"}, {"max_price_cents": 0},
            ):
                assert (await client.get(f"{LISTINGS}/", params=bad)).status_code == 422

    run_api(scenario)
