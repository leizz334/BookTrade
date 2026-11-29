from uuid import UUID

from src.config import Config

from test_authorization import sign_in
from test_flash_inventory import FLASH, decision, flash_listing, open_activity, stock, terms
from test_order_creation import place_order


def test_flash_demo_payment_is_scoped_and_idempotent(run_api, identity, monkeypatch, flash_mode):
    async def scenario(client):
        owner, seller_headers = await sign_in(client, identity())
        buyer, buyer_headers = await sign_in(client, identity('b'))
        _, admin_headers = await sign_in(client, identity('c'), 'admin')
        async with flash_listing(client, owner, seller_headers, stock=3) as listing:
            created = await client.post(FLASH+'/', headers=seller_headers, json=await terms(listing, quota=1))
            activity = UUID(created.json()['uid'])
            await open_activity(activity)
            order = await decision(activity, buyer, 'browser-payment')
            endpoint = f'{FLASH}/orders/{order.order_uid}/simulate-payment'
            assert (await client.post(endpoint)).status_code == 401
            assert (await client.post(endpoint, headers=seller_headers)).status_code == 403
            assert (await client.post(endpoint, headers=admin_headers)).status_code == 404
            with monkeypatch.context() as gate:
                gate.setattr(Config, 'FLASH_SALE_TEST_MODE', False)
                assert not (await client.get(FLASH+'/capabilities')).json()['test_purchases']
                assert (await client.post(endpoint, headers=buyer_headers)).status_code == 404
            first = await client.post(endpoint, headers=buyer_headers)
            again = await client.post(endpoint, headers=buyer_headers)
            assert first.status_code == again.status_code == 200 and first.json() == again.json()
            assert first.json()['amount_cents'] == 499
            ordinary = await place_order(client,buyer_headers,listing,'ordinary')
            demo = f'{FLASH}/orders/{ordinary.json()["uid"]}/simulate-payment'
            assert (await client.post(demo,headers=buyer_headers)).status_code == 404
            assert await stock(listing) == (1,1,0)
    run_api(scenario)
