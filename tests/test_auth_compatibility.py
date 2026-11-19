from io import StringIO
from threading import get_ident
from uuid import UUID

from alembic import command
from alembic.config import Config
import pytest
from sqlalchemy import text

from src.auth import routes
from src.auth.utils import generate_passwd_hash
from src.db.main import async_engine

from test_authentication import AUTH, login, signup


@pytest.mark.parametrize("legacy_password", [" " * 8, "legacy-long-password" * 5])
def test_existing_account_can_use_old_credential_format(run_api, identity, monkeypatch, legacy_password):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        account = identity()
        uid = UUID(await signup(client, account))
        legacy_address = f"{account['username']}-legacy"
        try:
            async with async_engine.begin() as connection:
                await connection.execute(
                    text("UPDATE users SET email = :email, password_hash = :password_hash WHERE uid = :uid"),
                    {"email": legacy_address, "password_hash": generate_passwd_hash(legacy_password), "uid": uid},
                )
            response = await login(client, {**account, "email": legacy_address, "password": legacy_password})
            assert response.status_code == 200, response.text
        finally:
            async with async_engine.begin() as connection:
                await connection.execute(
                    text("UPDATE users SET email = :email WHERE uid = :uid"),
                    {"email": account["email"], "uid": uid},
                )

    run_api(scenario)


def test_dispatch_offloads_publishing_and_uses_stored_recipient(run_api, identity, monkeypatch):
    dispatches = []
    monkeypatch.setattr(routes.send_email, "delay", lambda recipients, *args: dispatches.append((get_ident(), recipients)))

    async def scenario(client):
        account = identity()
        uid = UUID(await signup(client, account))
        stored = account["email"].upper()
        async with async_engine.begin() as connection:
            await connection.execute(text("UPDATE users SET email = :email WHERE uid = :uid"), {"email": stored, "uid": uid})
        response = await client.post(f"{AUTH}/password-reset-request", json={"email": account["email"]})
        assert response.status_code == 200
        assert dispatches[-1][1] == [stored]
        assert all(thread != get_ident() for thread, _ in dispatches)

    run_api(scenario)


def test_account_migration_can_generate_offline_sql():
    output = StringIO()
    # Offline SQL generation in this process must preserve the test runner loggers.
    config = Config(output_buffer=output)
    config.set_main_option("script_location", "migrations")
    command.upgrade(config, "a04d79012711:b734db4c1e01", sql=True)
    sql = output.getvalue()
    assert "Resolve duplicate normalized users.email" in sql
    assert "CREATE UNIQUE INDEX uq_users_email_normalized" in sql
    assert "CREATE UNIQUE INDEX uq_users_username_normalized" in sql
