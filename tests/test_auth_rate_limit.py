import asyncio
from types import SimpleNamespace

import httpx
from redis.exceptions import ConnectionError

from src import app
from src.auth import routes
from src.config import Config
from src.db import redis as redis_store

from test_authentication import AUTH, login, signup


def rule(monkeypatch, name, *, ip=10, account=3, window_seconds=60):
    monkeypatch.setitem(
        vars(Config), f"AUTH_{name}_RATE_LIMIT",
        SimpleNamespace(ip=ip, account=account, window_seconds=window_seconds),
    )


def peer_client(ip):
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app, client=(ip, 50000), raise_app_exceptions=False),
        base_url="http://localhost",
    )


async def attempt(client, email, **kwargs):
    return await client.post(f"{AUTH}/login", json={"email": email, "password": "wrong-password"}, **kwargs)


def test_account_and_ip_keys_do_not_contain_raw_identifiers():
    from src.auth.rate_limit import limit_key, peer_ip
    from starlette.requests import Request

    request = Request({"type": "http", "client": ("::ffff:192.0.2.4", 123), "headers": [
        (b"x-forwarded-for", b"1.1.1.1"),
    ]})
    assert peer_ip(request) == "192.0.2.4"
    one = limit_key("login", "account", " Alice@Example.org ")
    assert one == limit_key("login", "account", "alice@example.org")
    assert "alice" not in one.lower() and "example" not in one.lower()
    assert one != limit_key("resend", "account", "alice@example.org")


def test_login_limits_both_account_and_ip_and_ignores_fake_forwarding(run_api, identity, monkeypatch):
    rule(monkeypatch, "LOGIN", ip=3, account=2)
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        user = identity()
        await signup(client, user)
        email = user["email"]
        other = identity("b")["email"]
        fresh = identity("c")["email"]
        async with peer_client("192.0.2.11") as a, peer_client("192.0.2.12") as b:
            assert (await attempt(a, email)).status_code == 401
            assert (await attempt(b, " " + email.upper() + " ")).status_code == 401
            cap = await attempt(a, email)
            assert cap.status_code == 429 and 1 <= int(cap.headers["retry-after"]) <= 60
            assert cap.json()["error_code"] == "auth_rate_limited"
            assert (await login(b, user)).status_code == 429

            assert (await attempt(a, other)).status_code == 401
            assert (await attempt(a, identity("d")["email"])).status_code == 401
            spoofed = await attempt(a, fresh, headers={
                "X-Forwarded-For": "192.0.2.99", "Forwarded": "for=192.0.2.99", "X-Real-IP": "192.0.2.99",
            })
            assert spoofed.status_code == 429
            assert (await attempt(b, fresh)).status_code == 401
            assert (await attempt(b, fresh)).status_code == 401

    run_api(scenario)


def test_parallel_attempts_are_counted_atomically_and_window_expires(run_api, identity, monkeypatch):
    rule(monkeypatch, "LOGIN", ip=20, account=3, window_seconds=2)

    async def scenario(client):
        email = identity()["email"]
        responses = await asyncio.gather(*(attempt(client, email) for _ in range(12)))
        assert sorted(response.status_code for response in responses) == [401] * 3 + [429] * 9
        keys = [key async for key in redis_store.token_blocklist.scan_iter(
            match=f"{redis_store.AUTH_KEY_PREFIX}limit:v1:login:*",
        )]
        assert len(keys) == 2 and all(email.encode() not in key for key in keys)
        assert all(response.headers["retry-after"] in {"1", "2"} for response in responses if response.status_code == 429)
        async with asyncio.timeout(4):
            while await redis_store.token_blocklist.exists(*keys):
                await asyncio.sleep(0.05)
        assert (await attempt(client, email)).status_code == 401

    run_api(scenario)


def test_sensitive_mail_uses_separate_quotas_and_throttles_before_enqueue(run_api, identity, monkeypatch):
    from test_registration import verification_events

    rule(monkeypatch, "RESEND", account=1)
    rule(monkeypatch, "RESET", account=1)
    deliveries = []
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: deliveries.append(args))

    async def scenario(client):
        user = identity()
        signup_response = await client.post(f"{AUTH}/signup", json=user)
        assert signup_response.status_code == 201
        uid = signup_response.json()["user"]["uid"]
        credentials = {key: user[key] for key in ("email", "password")}
        assert (await client.post(f"{AUTH}/resend-verification", json=credentials)).status_code == 200
        resp = await client.post(f"{AUTH}/resend-verification", json=credentials)
        assert resp.status_code == 429 and int(resp.headers["retry-after"]) > 0
        assert len(await verification_events(uid)) == 2
        assert not deliveries

        address = {"email": user["email"]}
        assert (await client.post(f"{AUTH}/password-reset-request", json=address)).status_code == 200
        assert (await client.post(f"{AUTH}/password-reset-request", json=address)).status_code == 429
        assert len(deliveries) == 1
        assert (await attempt(client, address["email"])).status_code == 401

    run_api(scenario)


def test_rate_limiter_outage_fails_closed_and_recovers(run_api, identity, monkeypatch):
    deliveries = []
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: deliveries.append(args))

    async def offline(*args):
        raise ConnectionError("synthetic broker failure")

    async def scenario(client):
        user = identity()
        credentials = {key: user[key] for key in ("email", "password")}
        with monkeypatch.context() as fault:
            fault.setattr(redis_store.token_blocklist, "eval", offline)
            for path, payload in (
                ("login", credentials), ("resend-verification", credentials),
                ("password-reset-request", {"email": user["email"]}), ("signup", user),
            ):
                response = await client.post(f"{AUTH}/{path}", json=payload)
                assert response.status_code == 503
                assert response.json()["error_code"] == "authentication_unavailable"
        assert deliveries == []
        assert (await client.post(f"{AUTH}/signup", json=user)).status_code == 201
        assert deliveries == []

    run_api(scenario)
