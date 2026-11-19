import asyncio
import re

import pytest
from itsdangerous.timed import TimestampSigner
from kombu.exceptions import OperationalError
from pydantic import ValidationError
from sqlalchemy import text

from src.auth import routes
from src.auth.schemas import UserCreateModel
from src.auth.service import UserService
from src.auth.utils import EMAIL_TOKEN_TTL, create_email_token, decode_email_token
from src.db.main import get_session
from src.errors import InvalidEmailToken, UserAlreadyExists
from uuid import uuid4
from src.db.main import async_engine

AUTH = "/api/v1/auth"


async def find_user(email):
    async with async_engine.connect() as connection:
        result = await connection.execute(
            text("SELECT username, email, password_hash, is_verified, role FROM users WHERE email = :email"),
            {"email": email},
        )
        return result.mappings().one_or_none()


def test_registration_schema_normalizes_and_validates(identity):
    user = identity()
    normalized = UserCreateModel(**{**user, "email": f" {user['email'].upper()} ", "username": user["username"].upper()})
    assert normalized.email == user["email"]
    assert normalized.username == user["username"]
    for changes in ({"email": "bad-address"}, {"first_name": " "}, {"password": "é" * 37}):
        with pytest.raises(ValidationError):
            UserCreateModel(**{**user, **changes})


def test_signup_and_mail_validation_persist_state(run_api, identity, monkeypatch):
    deliveries = []
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: deliveries.append(args))

    async def scenario(client):
        user = identity()
        response = await client.post(f"{AUTH}/signup", json={
            **user, "email": f" {user['email'].upper()} ", "username": user["username"].upper(),
        })
        assert response.status_code == 201, response.json()
        visible = response.json()["user"]
        assert visible["email"] == user["email"] and visible["username"] == user["username"]
        assert "password_hash" not in visible and "password" not in visible
        row = await find_user(user["email"])
        assert row["role"] == "user" and not row["is_verified"]
        assert row["password_hash"] != user["password"]
        recipients, _, body = deliveries[0]
        assert recipients == [user["email"]]
        token = re.search(r'/verify/([^"]+)', body)[1]
        reset_attempt = await client.post(f"{AUTH}/password-reset-confirm/{token}", json={
            "new_password": "test-replacement", "confirm_new_password": "test-replacement",
        })
        assert reset_attempt.status_code == 400
        assert (await find_user(user["email"]))["password_hash"] == row["password_hash"]
        valid = await client.get(f"{AUTH}/verify/{token}")
        assert valid.status_code == 200
        assert (await find_user(user["email"]))["is_verified"]
        assert (await client.get(f"{AUTH}/verify/{token}")).status_code == 200
        assert (await client.get(f"{AUTH}/verify/malformed")).status_code == 400

    run_api(scenario)


@pytest.mark.parametrize("collision", ["email", "username"])
def test_concurrent_signup_conflict_rolls_back(run_api, identity, monkeypatch, collision):
    deliveries = []
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: deliveries.append(args))

    async def scenario(client):
        original = identity()
        duplicate = {**identity("b"), collision: original[collision].upper()}
        responses = await asyncio.gather(*[
            client.post(f"{AUTH}/signup", json=item) for item in (original, duplicate)
        ])
        assert sorted(response.status_code for response in responses) == [201, 409]
        assert len(deliveries) == 1
        assert next(r for r in responses if r.status_code == 409).json()["error_code"] == "user_exists"
        if collision == "username":
            rejected_email = next(
                item["email"].lower() for item, response in zip((original, duplicate), responses)
                if response.status_code == 409
            )
            assert await find_user(rejected_email) is None
        retry = await client.post(f"{AUTH}/signup", json=identity("c"))
        assert retry.status_code == 201

    run_api(scenario)


def test_queue_failure_leaves_account_recoverable(run_api, identity, monkeypatch):
    def fail(*args):
        raise OperationalError("test broker offline")

    monkeypatch.setattr(routes.send_email, "delay", fail)

    async def scenario(client):
        user = identity()
        result = await client.post(f"{AUTH}/signup", json=user)
        assert result.status_code == 503 and result.json()["error_code"] == "verification_unavailable"
        assert not (await find_user(user["email"]))["is_verified"]
        deliveries = []
        monkeypatch.setattr(routes.send_email, "delay", lambda *args: deliveries.append(args))
        retry = await client.post(f"{AUTH}/resend-verification", json={
            "email": user["email"], "password": user["password"],
        })
        assert retry.status_code == 200 and len(deliveries) == 1

    run_api(scenario)



def test_verification_token_expires(monkeypatch):
    issued_at = TimestampSigner.get_timestamp(TimestampSigner("fixture"))
    user_uid = uuid4()
    token = create_email_token(user_uid, "verify")
    assert decode_email_token(token, "verify") == user_uid
    monkeypatch.setattr(TimestampSigner, "get_timestamp", lambda self: issued_at + EMAIL_TOKEN_TTL["verify"] + 5)
    with pytest.raises(InvalidEmailToken):
        decode_email_token(token, "verify")


def test_unique_violation_keeps_same_session_usable(run_api, identity):
    async def scenario(client):
        service = UserService()
        async for session in get_session():
            account = UserCreateModel(**identity())
            await service.create_user(account, session)
            with pytest.raises(UserAlreadyExists):
                await service.create_user(account, session)
            pending = await service.create_user(UserCreateModel(**identity("b")), session)
            assert pending.email == identity("b")["email"]

    run_api(scenario)
