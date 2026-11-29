from uuid import UUID, uuid4

from sqlalchemy import select

from src.config import Config
from src.db.main import async_engine
from src.db.models import OutboxEvent

from test_authorization import book_resources, sign_in
from test_book_cache import BOOKS


def test_request_ids_are_server_generated_and_metrics_use_route_templates(run_api, identity, monkeypatch):
    monkeypatch.setattr(Config, 'METRICS_ENABLED', True)

    async def scenario(client):
        uid = uuid4()
        response = await client.get(f'{BOOKS}/{uid}', headers={'X-Request-ID': 'must-not-echo'})
        assert response.status_code == 404
        assert UUID(response.headers['x-request-id']).version == 4
        data = (await client.get('/metrics')).text
        assert 'route="/api/v1/books/{book_uid}"' in data
        assert str(uid) not in data and 'must-not-echo' not in data
        assert 'booktrade_cache_events_total' in data
        monkeypatch.setattr(Config, 'METRICS_ENABLED', False)
        assert (await client.get('/metrics')).status_code == 404

    run_api(scenario)


def test_business_outbox_persists_request_trace_without_changing_payload(run_api, identity):
    async def scenario(client):
        owner, headers = await sign_in(client, identity())
        async with book_resources(owner) as record:
            response = await client.patch(f'{BOOKS}/{record["book"]}', headers=headers, json={'title': 'Trace fixture'})
            assert response.status_code == 200
            request = UUID(response.headers['X-Request-ID'])
            async with async_engine.connect() as conn:
                trace_id, payload = (await conn.execute(select(OutboxEvent.trace_id, OutboxEvent.payload).where(
                    OutboxEvent.trace_id == request,
                ))).one()
                assert trace_id == request and payload['book_uids'] == [str(record['book'])]
                assert 'trace_id' not in payload

    run_api(scenario)
