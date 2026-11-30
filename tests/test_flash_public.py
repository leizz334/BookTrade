from datetime import datetime
from uuid import UUID

from sqlalchemy import event

from src.db.main import async_engine
from src.flash_sales.service import FlashSaleService

from test_authorization import sign_in
from test_flash_inventory import FLASH, flash_listing, sessions, terms


def test_public_flash_product_matches_listing_in_one_select(run_api, identity, flash_mode):
    async def scenario(client):
        seller, headers = await sign_in(client, identity())
        async with flash_listing(client, seller, headers, stock=5) as listing:
            created = await client.post(FLASH + '/', headers=headers, json=await terms(listing, quota=2))
            assert created.status_code == 201, created.text
            uid = UUID(created.json()['uid'])
            statements = []

            def count(_conn, _cursor, statement, *_args):
                if statement.lstrip().upper().startswith('SELECT'):
                    statements.append(statement)

            event.listen(async_engine.sync_engine, 'before_cursor_execute', count)
            try:
                async with sessions() as session:
                    rows = await FlashSaleService().page(session, 1, 100)
                    activity = next(row for row in rows if row.uid == uid)
                    assert len(statements) == 1, statements
                    assert activity.listing.uid == listing
                    assert activity.listing.book.uid == activity.listing.book_uid
                    assert activity.listing.seller_uid == UUID(str(seller))
                    assert activity.server_time.tzinfo is not None
            finally:
                event.remove(async_engine.sync_engine, 'before_cursor_execute', count)
            detail = await client.get(f'{FLASH}/{uid}')
            assert detail.status_code == 200, detail.text
            public = detail.json()
            original = (await client.get(f'/api/v1/listings/{listing}?include_context=true')).json()
            assert public['listing'] == original
            assert public['available'] == public['quota'] == 2
            assert datetime.fromisoformat(public['server_time']).tzinfo is not None
            assert detail.headers['cache-control'] == 'no-store'
            assert 'password' not in detail.text and 'email' not in detail.text
            page = await client.get(FLASH + '/')
            assert page.status_code == 200 and page.headers['cache-control'] == 'no-store'
            assert any(row['uid'] == str(uid) for row in page.json()['items'])
    run_api(scenario)
