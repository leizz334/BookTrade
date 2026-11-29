import json
from time import perf_counter
from uuid import UUID

from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlmodel.ext.asyncio.session import AsyncSession

from src import app
from src.auth.service import UserService
from src.config import Config
from src.db.main import get_session
from src.db.models import User

from test_authorization import book_resources, sign_in
from test_book_cache import count_selects


def test_authenticated_read_skips_profile_queries_but_me_preserves_profile(run_api, identity, monkeypatch):
    async def scenario(client):
        owner, headers = await sign_in(client, identity())
        async with book_resources(owner) as records:
            async def previous(self, uid: UUID, session, *, for_update=False):
                return await session.get(User, uid, with_for_update=for_update)

            async def sample():
                start = perf_counter()
                with count_selects() as queries:
                    for _ in range(12):
                        response = await client.get('/api/v1/favorites/', headers=headers)
                        assert response.status_code == 200 and response.json()['items'] == []
                return {'selects': len(queries), 'elapsed_ms': round((perf_counter()-start)*1000, 2)}

            # Warm SQL statement compilation and the connection first for both variants.
            await sample()
            optimized = await sample()
            with monkeypatch.context() as baseline:
                baseline.setattr(UserService, 'get_user_by_uid', previous)
                await sample()
                before = await sample()
            assert optimized['selects'] == 24 and before['selects'] > 24
            profile = await client.get('/api/v1/auth/me', headers=headers)
            assert profile.status_code == 200 and [book['uid'] for book in profile.json()['books']] == [str(records['book'])]
            assert len(profile.json()['reviews']) == 1
            print('IDENTITY_SQL', json.dumps({'baseline': before, 'optimized': optimized}))
    run_api(scenario)


def test_database_pool_exhaustion_has_bounded_503_and_recovers(run_api, identity, monkeypatch):
    async def scenario(client):
        _, headers = await sign_in(client, identity())
        engine = create_async_engine(Config.DATABASE_URL, pool_size=1, max_overflow=0, pool_timeout=.05, hide_parameters=True)
        sessions = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

        async def small_session():
            async with sessions() as session:
                yield session

        monkeypatch.setitem(app.dependency_overrides, get_session, small_session)
        try:
            async with engine.connect():
                response = await client.get('/api/v1/favorites/', headers=headers)
                assert response.status_code == 503 and response.headers['retry-after'] == '1'
                assert response.json()['error_code'] == 'database_busy'
                assert engine.pool.checkedout() == 1
            assert (await client.get('/api/v1/favorites/', headers=headers)).status_code == 200
        finally:
            await engine.dispose()
    run_api(scenario)
