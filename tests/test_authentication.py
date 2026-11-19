import asyncio
from datetime import datetime, timedelta, timezone
import re

import jwt
import pytest
from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy import text

from src.auth import routes
from src.auth.utils import decode_token, issue_session_tokens
from src.db import redis as redis_store
from src.db.models import User
from src.errors import InvalidToken
from uuid import uuid4
from src.db.main import async_engine

AUTH = "/api/v1/auth"


def bearer(token):
    return {"Authorization": f"Bearer {token}"}


async def signup(client, account, *, verified=True):
    created = await client.post(f"{AUTH}/signup", json=account)
    assert created.status_code == 201, created.json()
    if verified:
        await set_verified(account["email"], True)
    return created.json()["user"]["uid"]


async def set_verified(email, verified):
    async with async_engine.begin() as connection:
        await connection.execute(
            text("UPDATE users SET is_verified = :verified WHERE email = :email"),
            {"verified": verified, "email": email},
        )


async def login(client, account):
    return await client.post(f"{AUTH}/login", json={"email": account["email"], "password": account["password"]})


def test_auth_errors_and_current_account_status(run_api, identity, monkeypatch):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        account = identity()
        await signup(client, account, verified=False)
        denied = await login(client, account)
        assert denied.status_code == 403 and denied.json()["error_code"] == "account_not_verified"
        anonymous = await client.get(f"{AUTH}/me")
        assert anonymous.status_code == 401 and anonymous.headers["www-authenticate"] == "Bearer"
        wrong = await login(client, {**account, "password": "incorrect-password"})
        assert wrong.status_code == 401 and wrong.json()["error_code"] == "invalid_email_or_password"
        bad_input = await login(client, {**account, "password": "validation-secret" * 300})
        assert bad_input.status_code == 422 and "validation-secret" not in bad_input.text
        await set_verified(account["email"], True)
        response = await login(client, account)
        assert response.status_code == 200
        access = response.json()["access_token"]
        assert (await client.get(f"{AUTH}/me", headers=bearer(access))).status_code == 200
        await set_verified(account["email"], False)
        denied = await client.get(f"{AUTH}/me", headers=bearer(access))
        assert denied.status_code == 403 and denied.json()["error_code"] == "account_not_verified"

    run_api(scenario)


def test_refresh_rotation_and_session_logout(run_api, identity, monkeypatch):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        account = identity()
        await signup(client, account)
        credentials = (await login(client, account)).json()
        access, refresh = credentials["access_token"], credentials["refresh_token"]
        claims = jwt.decode(access, options={"verify_signature": False})
        now = datetime.now(timezone.utc).timestamp()
        assert 3590 <= claims["exp"] - now <= 3600
        assert (await client.get(f"{AUTH}/me", headers=bearer(refresh))).status_code == 401
        assert (await client.get(f"{AUTH}/refresh_token", headers=bearer(access))).status_code == 401
        responses = await asyncio.gather(*[
            client.get(f"{AUTH}/refresh_token", headers=bearer(refresh)) for _ in range(2)
        ])
        assert sorted(response.status_code for response in responses) == [200, 401]
        rotated = next(response.json() for response in responses if response.status_code == 200)
        assert rotated["refresh_token"] != refresh
        assert (await client.post(f"{AUTH}/logout", headers=bearer(rotated["access_token"]))).status_code == 200
        assert (await client.get(f"{AUTH}/me", headers=bearer(access))).status_code == 401
        assert (await client.get(f"{AUTH}/refresh_token", headers=bearer(rotated["refresh_token"]))).status_code == 401

    run_api(scenario)


def test_password_reset_rejects_replay_and_revokes_old_credentials(run_api, identity, monkeypatch):
    deliveries = []
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: deliveries.append(args))

    async def scenario(client):
        account = identity()
        await signup(client, account)
        tokens = (await login(client, account)).json()
        assert (await client.post(f"{AUTH}/password-reset-request", json={"email": account["email"]})).status_code == 200
        token = re.search(r'/password-reset-confirm/([^"]+)', deliveries[-1][2])[1]
        data = {"new_password": "reset-synthetic-password", "confirm_new_password": "reset-synthetic-password"}
        assert (await client.post(f"{AUTH}/password-reset-confirm/{token}", json=data)).status_code == 200
        assert (await client.post(f"{AUTH}/password-reset-confirm/{token}", json=data)).status_code == 400
        assert (await login(client, account)).status_code == 401
        assert (await login(client, {**account, "password": data["new_password"]})).status_code == 200
        assert (await client.get(f"{AUTH}/me", headers=bearer(tokens["access_token"]))).status_code == 401
        assert (await client.get(f"{AUTH}/refresh_token", headers=bearer(tokens["refresh_token"]))).status_code == 401

    run_api(scenario)


def test_expired_access_token_is_rejected(run_api, identity, monkeypatch):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        account = identity()
        await signup(client, account)
        token = (await login(client, account)).json()["access_token"]
        claims = jwt.decode(token, options={"verify_signature": False})
        assert abs(claims["iat"] - datetime.now(timezone.utc).timestamp()) < 5

        class Later(datetime):
            @classmethod
            def now(cls, tz=None):
                return datetime.now(tz) + timedelta(hours=2)

        monkeypatch.setattr(jwt.api_jwt, "datetime", Later)
        response = await client.get(f"{AUTH}/me", headers=bearer(token))
        assert response.status_code == 401 and response.json()["error_code"] == "invalid_token"

    run_api(scenario)



def test_signed_jwt_pair_has_typed_claims_and_rejects_a_non_jwt():
    user = User(uid=uuid4(), email="fixture@example.org", role="user", password_hash="fixture-hash")
    tokens = issue_session_tokens(user)
    access = decode_token(tokens["access_token"])
    refresh = decode_token(tokens["refresh_token"])
    assert access.sub == refresh.sub == user.uid
    assert access.sid == refresh.sid and access.jti != refresh.jti
    assert access.token_use == "access" and refresh.token_use == "refresh"
    assert access.exp - access.iat == 3600
    assert refresh.exp - refresh.iat == 172800
    with pytest.raises(InvalidToken):
        decode_token("invalid-jwt")


def test_redis_unavailability_fails_closed(run_api, identity, monkeypatch):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def unavailable(*args):
        raise RedisConnectionError()

    async def scenario(client):
        account = identity()
        await signup(client, account)
        access = (await login(client, account)).json()["access_token"]
        monkeypatch.setattr(redis_store.token_blocklist, "exists", unavailable)
        denied = await client.get(f"{AUTH}/me", headers=bearer(access))
        assert denied.status_code == 503
        assert denied.json()["error_code"] == "authentication_unavailable"

    run_api(scenario)
