from datetime import datetime
from uuid import UUID

from sqlalchemy import text

from src.auth import routes
from src.db.main import async_engine

from test_authorization import API, book_resources, sign_in


def test_catalog_index_matches_existing_order_and_filters(run_api, identity, monkeypatch):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        owner, _ = await sign_in(client, identity())
        marker = identity()["username"]
        async with book_resources(owner) as first, book_resources(owner) as second, book_resources(owner) as third:
            uids = [row["book"] for row in (first, second, third)]
            tied = sorted(uids[:2], reverse=True)
            async with async_engine.begin() as connection:
                for uid, created in zip(uids, [datetime(2020, 1, 1)] * 2 + [None], strict=True):
                    await connection.execute(
                        text("UPDATE books SET title=:title,created_at=:created WHERE uid=:uid"),
                        {"uid": uid, "title": f"Catalog {marker}", "created": created},
                    )
                index = (await connection.execute(text("""
                    SELECT indexdef FROM pg_indexes
                    WHERE schemaname='public' AND tablename='books' AND indexname='ix_books_catalog_order'
                """))).scalar_one_or_none()
            assert index and "(created_at DESC NULLS LAST, uid DESC)" in index

            first_page = await client.get(f"{API}/books/", params={"q": marker, "page_size": 2})
            second_page = await client.get(f"{API}/books/", params={"q": marker, "page_size": 2, "page": 2})
            assert first_page.status_code == second_page.status_code == 200
            assert first_page.json()["has_next"] is True and second_page.json()["has_next"] is False
            assert [UUID(item["uid"]) for item in first_page.json()["items"]] == tied
            assert [UUID(item["uid"]) for item in second_page.json()["items"]] == [uids[2]]

    run_api(scenario)
