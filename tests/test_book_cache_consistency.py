import asyncio

from src.auth import routes
from src.books.cache import book_detail_cache
from src.books.service import BookService

from test_authorization import API, book_resources, sign_in
from test_book_cache import BOOKS
from test_listings import create_listing, listing_book


def test_book_and_review_commits_invalidate_detail(run_api, identity, monkeypatch):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        owner, headers = await sign_in(client, identity())
        async with book_resources(owner) as records:
            book = records["book"]
            path = f"{BOOKS}/{book}"
            key = book_detail_cache.key(book)
            assert (await client.get(path)).status_code == 200
            revised = await client.patch(path, headers=headers, json={"title": "Cache follows revisions"})
            assert revised.status_code == 200
            assert await book_detail_cache.redis.get(key) is None
            assert (await client.get(path)).json()["title"] == "Cache follows revisions"

            created = await client.post(
                f"{API}/reviews/book/{book}", headers=headers, json={"rating": 5, "review_text": "New review"},
            )
            assert created.status_code == 200 and await book_detail_cache.redis.get(key) is None
            review_path = f"{API}/reviews/{created.json()['uid']}"
            assert len((await client.get(path)).json()["reviews"]) == 2
            reviewed = await client.patch(review_path, headers=headers, json={"rating": 2})
            assert reviewed.status_code == 200 and await book_detail_cache.redis.get(key) is None
            assert 2 in {review["rating"] for review in (await client.get(path)).json()["reviews"]}
            assert (await client.delete(review_path, headers=headers)).status_code == 204
            assert await book_detail_cache.redis.get(key) is None
            assert len((await client.get(path)).json()["reviews"]) == 1

            assert (await client.delete(path, headers=headers)).status_code == 204
            assert await book_detail_cache.redis.get(key) is None
            assert (await client.get(path)).status_code == 404

    run_api(scenario)


def test_tag_changes_invalidate_all_linked_books(run_api, identity, monkeypatch):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        owner, headers = await sign_in(client, identity())
        _, admin = await sign_in(client, identity("b"), role="admin")
        async with book_resources(owner) as first, book_resources(owner) as second, book_resources(owner) as other:
            all_books = [row["book"] for row in (first, second, other)]
            keys = [book_detail_cache.key(book) for book in all_books]
            for book in all_books:
                assert (await client.get(f"{BOOKS}/{book}")).json()["tags"] == []

            payload = {"tags": [{"name": first["name"]}]}
            for book, key in zip(all_books[:2], keys[:2]):
                link = await client.post(f"{API}/tags/book/{book}/tags", headers=headers, json=payload)
                assert link.status_code == 200 and await book_detail_cache.redis.get(key) is None
                assert (await client.get(f"{BOOKS}/{book}")).json()["tags"][0]["name"] == first["name"]

            tag_path = f"{API}/tags/{first['tag']}"
            renamed = await client.put(tag_path, headers=admin, json={"name": first["name"] + "-new"})
            assert renamed.status_code == 200
            stale = await book_detail_cache.redis.mget(keys)
            assert stale[:2] == [None, None] and stale[2] is not None
            for book in all_books[:2]:
                assert (await client.get(f"{BOOKS}/{book}")).json()["tags"][0]["name"] == renamed.json()["name"]

            assert (await client.delete(tag_path, headers=admin)).status_code == 204
            stale = await book_detail_cache.redis.mget(keys)
            assert stale[:2] == [None, None] and stale[2] is not None
            for book in all_books[:2]:
                assert (await client.get(f"{BOOKS}/{book}")).json()["tags"] == []

    run_api(scenario)


def test_sql_rollback_leaves_existing_cache_intact(run_api, identity, monkeypatch):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        owner, headers = await sign_in(client, identity())
        async with listing_book(owner) as book:
            assert (await create_listing(client, headers, book)).status_code == 201
            path = f"{BOOKS}/{book}"
            original = await client.get(path)
            key = book_detail_cache.key(book)
            cached = await book_detail_cache.redis.get(key)
            assert cached is not None
            response = await client.delete(path, headers=headers)
            assert response.status_code == 409 and response.json()["error_code"] == "book_has_listings"
            assert await book_detail_cache.redis.get(key) == cached
            assert (await client.get(path)).json() == original.json()

    run_api(scenario)


def test_inflight_read_cannot_repopulate_after_successful_write(run_api, identity, monkeypatch):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        owner, headers = await sign_in(client, identity())
        async with book_resources(owner) as records:
            uid = records["book"]
            ready, continue_read = asyncio.Event(), asyncio.Event()
            get_book = BookService.get_book

            async def paused_read(service, book_uid, session, *, for_update=False):
                book = await get_book(service, book_uid, session, for_update=for_update)
                if book_uid == uid and not for_update and not ready.is_set():
                    ready.set()
                    await continue_read.wait()
                return book

            monkeypatch.setattr(BookService, "get_book", paused_read)
            path = f"{BOOKS}/{uid}"
            read = asyncio.create_task(client.get(path))
            try:
                await asyncio.wait_for(ready.wait(), 5)
                patch = await client.patch(path, headers=headers, json={"title": "Committed title"})
                assert patch.status_code == 200
            finally:
                continue_read.set()
                old = await read
            assert old.status_code == 200 and old.json()["title"] == "Original title"
            assert await book_detail_cache.redis.get(book_detail_cache.key(uid)) is None
            assert (await client.get(path)).json()["title"] == "Committed title"

    run_api(scenario)
