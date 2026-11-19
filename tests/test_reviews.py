from datetime import datetime
from uuid import uuid4

import pytest
from pydantic import ValidationError
from sqlalchemy import text

from src.auth import routes
from src.db.main import async_engine
from src.reviews.schemas import ReviewCreateModel

from test_authorization import API, book_resources, sign_in


def test_review_contract_checks_rating_and_text_and_has_partial_update():
    assert ReviewCreateModel(rating=5, review_text="  Good  ").review_text == "Good"
    for invalid in (0, 6, True, "5"):
        with pytest.raises(ValidationError):
            ReviewCreateModel(rating=invalid, review_text="Good")
    with pytest.raises(ValidationError):
        ReviewCreateModel(rating=3, review_text="   ")

    from src.reviews.schemas import ReviewUpdateModel

    assert ReviewUpdateModel(rating=1).model_dump(exclude_unset=True) == {"rating": 1}
    with pytest.raises(ValidationError):
        ReviewUpdateModel()
    with pytest.raises(ValidationError):
        ReviewUpdateModel(review_text=None)


def test_review_contract_rejects_nul_in_text():
    with pytest.raises(ValidationError):
        ReviewCreateModel(rating=3, review_text="Invalid\x00review")


def test_review_lifecycle_persists_relationship_and_enforces_author_or_admin(run_api, identity, monkeypatch):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        owner, owner_headers = await sign_in(client, identity())
        reviewer, reviewer_headers = await sign_in(client, identity("b"))
        _, admin_headers = await sign_in(client, identity("c"), role="admin")
        async with book_resources(owner) as records:
            create_path = f"{API}/reviews/book/{records['book']}"
            payload = {"rating": 5, "review_text": "   Great read   "}
            assert (await client.post(create_path, json=payload)).status_code == 401
            created = await client.post(create_path, headers=reviewer_headers, json=payload)
            assert created.status_code == 200, created.text
            review = created.json()
            assert review["rating"] == 5 and review["review_text"] == "Great read"
            assert (review["user_uid"], review["book_uid"]) == (str(reviewer), str(records["book"]))
            target = f"{API}/reviews/{review['uid']}"
            detail = await client.get(target, headers=owner_headers)
            assert detail.status_code == 200 and detail.json() == review
            assert (await client.patch(target, headers=owner_headers, json={"rating": 1})).status_code == 403
            assert (await client.delete(target, headers=owner_headers)).status_code == 403
            assert (await client.get(target, headers=reviewer_headers)).json() == review
            edited = await client.patch(target, headers=reviewer_headers, json={"review_text": "Thoughtful"})
            assert edited.status_code == 200 and edited.json()["rating"] == 5
            assert datetime.fromisoformat(edited.json()["update_at"]) > datetime.fromisoformat(review["update_at"])
            moderated = await client.patch(target, headers=admin_headers, json={"rating": 4})
            assert moderated.status_code == 200
            public = (await client.get(f"{API}/books/{records['book']}")).json()["reviews"]
            assert any(item["uid"] == review["uid"] and item["rating"] == 4 and item["review_text"] == "Thoughtful" for item in public)
            removed = await client.delete(target, headers=reviewer_headers)
            assert removed.status_code == 204 and not removed.content
            assert (await client.get(target, headers=reviewer_headers)).status_code == 404

    run_api(scenario)


def test_review_missing_resources_and_bad_inputs_do_not_write(run_api, identity, monkeypatch):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        owner, headers = await sign_in(client, identity())
        async with book_resources(owner) as records:
            marker = f"rejected-{uuid4()}"
            valid = {"rating": 3, "review_text": marker}
            missing = await client.post(f"{API}/reviews/book/{uuid4()}", headers=headers, json=valid)
            assert missing.status_code == 404 and missing.json()["error_code"] == "book_not_found"
            assert (await client.post(f"{API}/reviews/book/bad", headers=headers, json=valid)).status_code == 422
            for payload in (
                {**valid, "rating": 0}, {**valid, "review_text": " "}, {**valid, "review_text": "Invalid\x00body"},
                {**valid, "user_uid": str(uuid4())},
            ):
                denied = await client.post(f"{API}/reviews/book/{records['book']}", headers=headers, json=payload)
                assert denied.status_code == 422
            target = f"{API}/reviews/{uuid4()}"
            assert (await client.patch(target, headers=headers, json={"rating": 5})).status_code == 404
            assert (await client.delete(target, headers=headers)).status_code == 404
            async with async_engine.connect() as connection:
                count = (await connection.execute(text("SELECT count(*) FROM reviews WHERE review_text=:marker"), {"marker": marker})).scalar_one()
                assert count == 0

    run_api(scenario)
