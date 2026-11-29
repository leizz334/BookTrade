import asyncio
import re
from uuid import uuid4

import pytest
from itsdangerous.timed import TimestampSigner
from kombu.exceptions import OperationalError
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from src.auth import routes
from src.auth.notifications import VERIFY_EMAIL, deliver_verification, mail
from src.auth.schemas import UserCreateModel
from src.auth.service import UserService
from src.auth.utils import EMAIL_TOKEN_TTL, create_email_token, decode_email_token
from src.db.main import async_engine, get_session
from src.db.models import OutboxEvent
from src.errors import InvalidEmailToken, UserAlreadyExists

AUTH = "/api/v1/auth"


async def find_user(email):
    async with async_engine.connect() as connection:
        result = await connection.execute(
            text("SELECT uid, username, email, password_hash, is_verified, role FROM users WHERE email = :email"),
            {"email": email},
        )
        return result.mappings().one_or_none()


async def verification_events(*uids):
    async for session in get_session():
        query = select(OutboxEvent).where(
            OutboxEvent.event_type == VERIFY_EMAIL,
            OutboxEvent.payload["user_uid"].as_string().in_([str(uid) for uid in uids]),
        )
        return (await session.exec(query)).all()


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

    async def capture(message):
        deliveries.append(message)

    monkeypatch.setattr(mail, "send_message", capture)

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
        [event] = await verification_events(row["uid"])
        assert event.status == "PENDING" and event.payload == {"user_uid": str(row["uid"])}
        assert not deliveries
        await deliver_verification(async_sessionmaker(async_engine, class_=AsyncSession), event.payload)
        [message] = deliveries
        assert message.recipients == [user["email"]]
        body = message.body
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
def test_concurrent_signup_conflict_rolls_back(run_api, identity, collision):
    async def scenario(client):
        original = identity()
        duplicate = {**identity("b"), collision: original[collision].upper()}
        responses = await asyncio.gather(*[
            client.post(f"{AUTH}/signup", json=item) for item in (original, duplicate)
        ])
        assert sorted(response.status_code for response in responses) == [201, 409]
        winner = next(response.json()["user"]["uid"] for response in responses if response.status_code == 201)
        assert len(await verification_events(winner)) == 1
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
        assert result.status_code == 201
        row = await find_user(user["email"])
        assert not row["is_verified"]
        [event] = await verification_events(row["uid"])
        assert event.status == "PENDING"
        retry = await client.post(f"{AUTH}/resend-verification", json={
            "email": user["email"], "password": user["password"],
        })
        assert retry.status_code == 200
        assert len(await verification_events(row["uid"])) == 2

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
