import asyncio
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError
from sqlalchemy import text
from sqlmodel.ext.asyncio.session import AsyncSession

from src.auth import routes
from src.db.main import async_engine
from src.db.models import Book, Tag
from src.tags.schemas import TagAddModel, TagCreateModel

from test_authorization import API, book_resources, sign_in


def test_tag_input_rejects_blank_or_oversized_values():
    assert TagCreateModel(name="  Classic ").name == "Classic"
    for bad in (" ", "a" * 101, "embedded\x00null"):
        with pytest.raises(ValidationError):
            TagCreateModel(name=bad)
    with pytest.raises(ValidationError):
        TagAddModel(tags=[])


def test_global_tag_admin_permissions_and_conflict_rollback(run_api, identity, monkeypatch):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        _, user = await sign_in(client, identity())
        _, admin = await sign_in(client, identity("b"), role="admin")
        marker = f"tag-{uuid4().hex}"
        first = f"{marker} Alpha"
        second = f"{marker} Beta"
        collection = f"{API}/tags/"
        try:
            assert (await client.post(collection, json={"name": first})).status_code == 401
            assert (await client.post(collection, headers=user, json={"name": first})).status_code == 403
            responses = await asyncio.gather(
                client.post(collection, headers=admin, json={"name": first}),
                client.post(collection, headers=admin, json={"name": first.upper()}),
            )
            assert sorted(item.status_code for item in responses) == [201, 409]
            first_id = next(item.json()["uid"] for item in responses if item.status_code == 201)
            created = await client.post(collection, headers=admin, json={"name": second})
            assert created.status_code == 201
            second_id = created.json()["uid"]
            target = f"{API}/tags/{second_id}"
            assert (await client.put(target, headers=user, json={"name": second})).status_code == 403
            rejected = await client.put(target, headers=admin, json={"name": " " + first.upper() + " "})
            assert rejected.status_code == 409 and rejected.json()["error_code"] == "tag_exists"
            async with async_engine.connect() as connection:
                row = (await connection.execute(text("SELECT name FROM tags WHERE uid=:uid"), {"uid": UUID(second_id)})).scalar_one()
                assert row == second
            renamed = await client.put(target, headers=admin, json={"name": second.upper()})
            assert renamed.status_code == 200 and renamed.json()["name"] == second.upper()
            assert (await client.delete(f"{API}/tags/{first_id}", headers=admin)).status_code == 204
            assert (await client.delete(f"{API}/tags/{first_id}", headers=admin)).status_code == 404
            assert (await client.put(f"{API}/tags/{uuid4()}", headers=admin, json={"name": second})).status_code == 404
            assert (await client.delete(f"{API}/tags/not-a-uuid", headers=admin)).status_code == 422
            assert (await client.get(collection, headers=user)).status_code == 200
        finally:
            async with async_engine.begin() as connection:
                await connection.execute(text("DELETE FROM tags WHERE lower(name) LIKE :names"), {"names": marker + "%"})

    run_api(scenario)


def test_tag_association_is_atomic_and_idempotent_and_delete_preserves_book(run_api, identity, monkeypatch):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        owner, headers = await sign_in(client, identity())
        _, other = await sign_in(client, identity("b"))
        _, admin = await sign_in(client, identity("c"), role="admin")
        async with book_resources(owner) as records:
            path = f"{API}/tags/book/{records['book']}/tags"
            name, unknown = records["name"], records["name"] + "-unknown"
            valid = {"tags": [{"name": name}, {"name": name.upper()}]}
            try:
                assert (await client.post(path, headers=other, json=valid)).status_code == 403
                assert (await client.post(f"{API}/tags/book/{uuid4()}/tags", headers=headers, json=valid)).status_code == 404
                failed = await client.post(path, headers=headers, json={"tags": [{"name": name}, {"name": unknown}]})
                assert failed.status_code == 404 and failed.json()["error_code"] == "tag_not_found"
                async with async_engine.connect() as connection:
                    assert (await connection.execute(text("SELECT count(*) FROM booktag WHERE book_id=:book"), records)).scalar_one() == 0
                responses = await asyncio.gather(
                    client.post(path, headers=headers, json=valid),
                    client.post(path, headers=admin, json=valid),
                )
                assert all(item.status_code == 200 for item in responses), [item.text for item in responses]
                assert all([tag["uid"] for tag in item.json()["tags"]] == [str(records["tag"])] for item in responses)
                async with async_engine.connect() as connection:
                    assert (await connection.execute(text("SELECT count(*) FROM booktag WHERE book_id=:book"), records)).scalar_one() == 1
                delete = await client.delete(f"{API}/tags/{records['tag']}", headers=admin)
                assert delete.status_code == 204
                detail = await client.get(f"{API}/books/{records['book']}")
                assert detail.status_code == 200 and detail.json()["tags"] == []
                assert len(detail.json()["reviews"]) == 1
            finally:
                async with async_engine.begin() as connection:
                    await connection.execute(text("DELETE FROM booktag WHERE book_id=:book"), records)
                    await connection.execute(text("DELETE FROM tags WHERE name=:unknown"), {"unknown": unknown})

    run_api(scenario)



def test_legacy_tag_with_surrounding_whitespace_can_be_attached(run_api, identity, monkeypatch):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        owner, headers = await sign_in(client, identity())
        _, admin = await sign_in(client, identity("b"), role="admin")
        async with book_resources(owner) as records:
            name = records["name"]
            async with async_engine.begin() as connection:
                await connection.execute(
                    text("UPDATE tags SET name=:legacy WHERE uid=:tag"),
                    {"legacy": f"\t{name}\n", "tag": records["tag"]},
                )
            linked = await client.post(
                f"{API}/tags/book/{records['book']}/tags", headers=headers, json={"tags": [{"name": name.upper()}]}
            )
            assert linked.status_code == 200 and linked.json()["tags"][0]["uid"] == str(records["tag"])
            duplicate = await client.post(f"{API}/tags/", headers=admin, json={"name": name})
            assert duplicate.status_code == 409

    run_api(scenario)


def test_concurrent_book_and_tag_deletion_cascades_link_once(run_api, identity, monkeypatch):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)
    get = AsyncSession.get

    async def scenario(client):
        owner, headers = await sign_in(client, identity())
        _, admin = await sign_in(client, identity("b"), role="admin")
        async with book_resources(owner) as records:
            async with async_engine.begin() as connection:
                await connection.execute(text("INSERT INTO booktag VALUES (:book, :tag)"), records)
            deletes_ready = asyncio.Event()
            pending_deletes = set()

            async def get_for_both_deletes(session, entity, ident, **options):
                obj = await get(session, entity, ident, **options)
                if entity in (Book, Tag) and options.get("with_for_update"):
                    pending_deletes.add(entity)
                    if len(pending_deletes) == 2:
                        deletes_ready.set()
                    await asyncio.wait_for(deletes_ready.wait(), timeout=5)
                return obj

            monkeypatch.setattr(AsyncSession, "get", get_for_both_deletes)
            responses = await asyncio.gather(
                client.delete(f"{API}/books/{records['book']}", headers=headers),
                client.delete(f"{API}/tags/{records['tag']}", headers=admin),
            )
            assert [response.status_code for response in responses] == [204, 204]
            async with async_engine.connect() as connection:
                for table, key in (("books", "book"), ("tags", "tag"), ("reviews", "review")):
                    assert (await connection.execute(
                        text(f"SELECT count(*) FROM {table} WHERE uid=:{key}"), records
                    )).scalar_one() == 0
                assert (await connection.execute(
                    text("SELECT count(*) FROM booktag WHERE book_id=:book AND tag_id=:tag"), records
                )).scalar_one() == 0

    run_api(scenario)
