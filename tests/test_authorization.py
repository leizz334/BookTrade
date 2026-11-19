from contextlib import asynccontextmanager
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text

from src.auth import routes
from src.db.main import async_engine
from src.db.models import User
from src.errors import InsufficientPermission

from test_authentication import AUTH, bearer, login, signup

API = "/api/v1"
BOOK_FIELDS = {
    "title": "Changed by authorized caller", "author": "Author", "publisher": "Publisher",
    "page_count": 123, "language": "en",
}


async def set_role(uid, role):
    async with async_engine.begin() as connection:
        await connection.execute(text("UPDATE users SET role = :role WHERE uid = :uid"), {"uid": uid, "role": role})


async def sign_in(client, account, role="user"):
    uid = UUID(await signup(client, account))
    if role != "user":
        await set_role(uid, role)
    response = await login(client, account)
    assert response.status_code == 200
    return uid, bearer(response.json()["access_token"])


@asynccontextmanager
async def book_resources(owner):
    resources = {"owner": owner, "book": uuid4(), "review": uuid4(), "tag": uuid4(), "name": f"auth-{uuid4()}"}
    async with async_engine.begin() as connection:
        await connection.execute(text("""
            INSERT INTO books (uid, user_uid, title, author, publisher, published_date, page_count, language, created_at, update_at)
            VALUES (:book, :owner, 'Original title', 'Author', 'Publisher', CURRENT_DATE, 100, 'en', now(), now())
        """), resources)
        await connection.execute(text("""
            INSERT INTO reviews (uid, book_uid, user_uid, rating, review_text, created_at, update_at)
            VALUES (:review, :book, :owner, 4, 'Synthetic review', now(), now())
        """), resources)
        await connection.execute(text("INSERT INTO tags (uid, name, created_at) VALUES (:tag, :name, now())"), resources)
    try:
        yield resources
    finally:
        async with async_engine.begin() as connection:
            for statement in (
                "DELETE FROM booktag WHERE book_id = :book",
                "DELETE FROM reviews WHERE uid = :review",
                "DELETE FROM books WHERE uid = :book",
                "DELETE FROM tags WHERE uid = :tag",
            ):
                await connection.execute(text(statement), resources)


async def snapshot(resources):
    async with async_engine.connect() as connection:
        result = await connection.execute(text("""
            SELECT
                (SELECT title FROM books WHERE uid = :book),
                (SELECT book_uid FROM reviews WHERE uid = :review),
                (SELECT count(*) FROM booktag WHERE book_id = :book),
                (SELECT name FROM tags WHERE uid = :tag),
                (SELECT uid FROM reviews WHERE uid = :review)
        """), resources)
        return tuple(result.one())


@pytest.mark.parametrize("operation", ("book_update", "book_delete", "review_delete", "tag_link", "tag_update", "tag_delete"))
def test_cross_user_writes_deny_and_preserve_database(run_api, identity, monkeypatch, operation):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        owner, _ = await sign_in(client, identity())
        _, stranger = await sign_in(client, identity("b"))
        async with book_resources(owner) as records:
            book = f"{API}/books/{records['book']}"
            review = f"{API}/reviews/{records['review']}"
            tag = f"{API}/tags/{records['tag']}"
            commands = {
                "book_update": ("PATCH", book, BOOK_FIELDS),
                "book_delete": ("DELETE", book, None),
                "review_delete": ("DELETE", review, None),
                "tag_link": ("POST", f"{API}/tags/book/{records['book']}/tags", {"tags": [{"name": records["name"]}]}),
                "tag_update": ("PUT", tag, {"name": "Unauthorized rename"}),
                "tag_delete": ("DELETE", tag, None),
            }
            before = await snapshot(records)
            method, url, payload = commands[operation]
            response = await client.request(method, url, headers=stranger, json=payload)
            assert response.status_code == 403, response.text
            assert response.json()["error_code"] == "insufficient_permissions"
            assert await snapshot(records) == before

    run_api(scenario)


@pytest.mark.parametrize("delete_as_admin", [False, True])
def test_owner_and_admin_mutations_persist(run_api, identity, monkeypatch, delete_as_admin):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        owner, own = await sign_in(client, identity())
        _, admin = await sign_in(client, identity("b"), "admin")
        async with book_resources(owner) as records:
            book = f"{API}/books/{records['book']}"
            review = f"{API}/reviews/{records['review']}"
            tag = f"{API}/tags/{records['tag']}"
            link = f"{API}/tags/book/{records['book']}/tags"
            assert (await client.patch(book, headers=own, json=BOOK_FIELDS)).status_code == 200
            assert (await snapshot(records))[0] == BOOK_FIELDS["title"]
            admin_title = "Changed by administrator"
            assert (await client.patch(book, headers=admin, json={**BOOK_FIELDS, "title": admin_title})).status_code == 200
            assert (await client.post(link, headers=own, json={"tags": [{"name": records["name"]}]})).status_code == 200
            assert (await snapshot(records))[:3] == (admin_title, records["book"], 1)
            assert (await client.put(tag, headers=admin, json={"name": records["name"] + "-updated"})).status_code == 200
            assert (await client.delete(tag, headers=admin)).status_code == 204
            assert (await snapshot(records))[2:4] == (0, None)
            authorizer = admin if delete_as_admin else own
            assert (await client.delete(review, headers=authorizer)).status_code == 204
            assert (await snapshot(records))[4] is None
            assert (await client.delete(review, headers=own)).status_code == 404
            assert (await client.delete(book, headers=authorizer)).status_code == 204
            assert (await snapshot(records))[0] is None

    run_api(scenario)


def test_rbac_uses_current_database_role_and_restricts_generic_mail(run_api, identity, monkeypatch):
    deliveries = []
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: deliveries.append(args))

    async def scenario(client):
        uid, headers = await sign_in(client, identity())
        mail = {"addresses": [identity()["email"]]}
        assert (await client.post(f"{AUTH}/send_mail", json=mail)).status_code == 401
        assert (await client.post(f"{AUTH}/send_mail", json=mail, headers=headers)).status_code == 403
        assert (await client.get(f"{API}/reviews/", headers=headers)).status_code == 403
        assert len(deliveries) == 1
        await set_role(uid, "admin")
        assert (await client.post(f"{AUTH}/send_mail", json=mail, headers=headers)).status_code == 200
        assert len(deliveries) == 2
        assert (await client.get(f"{API}/reviews/", headers=headers)).status_code == 200
        await set_role(uid, "viewer")
        assert (await client.get(f"{API}/books/user/{uid}", headers=headers)).status_code == 403
        async with async_engine.begin() as connection:
            await connection.execute(text("DELETE FROM users WHERE uid = :uid"), {"uid": uid})
        assert (await client.get(f"{AUTH}/me", headers=headers)).status_code == 401

    run_api(scenario)


def test_owner_policy_allows_admin_and_owner_and_denies_unowned_resources():
    from src.auth.dependencies import require_owner_or_admin

    uid = uuid4()
    owner = User(uid=uid, role="user")
    admin = User(uid=uuid4(), role="admin")
    require_owner_or_admin(owner, uid)
    require_owner_or_admin(admin, None)
    with pytest.raises(InsufficientPermission):
        require_owner_or_admin(owner, None)
    with pytest.raises(InsufficientPermission):
        require_owner_or_admin(owner, uuid4())


    with pytest.raises(InsufficientPermission):
        require_owner_or_admin(User(uid=uid, role="viewer"), uid)
