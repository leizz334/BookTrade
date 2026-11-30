# Flash sales: isolated operation

`FLASH_SALE_TEST_MODE` defaults to `false`. Activity creation, admission, workers, request status and management actions require the isolated `booktrade_test` PostgreSQL role/database, loopback Redis DB 15 and a `booktrade:test:` prefix. Do not run the test and production stacks against the same databases. A Redis DB number is not a resource or eviction boundary. Use a no-eviction Redis with persistence appropriate for Streams; the eventual deployment work must isolate critical state from evictable caches.

1. Create an activity via `POST /api/v1/flash-sales/` as the Listing seller or an admin. It allocates `quota` from normal stock and snapshots `price_cents`. Call `POST /api/v1/flash-sales/{activity_uid}/activate` to warm the activity.
2. Run `python -m src.flash_sales.consumer <activity-uid> <generation>` with the same isolated configuration. Use the configured Outbox dispatcher and Celery worker to synchronize cancellations of open activities back to Redis, in addition to the catalog and verification work.
3. To buy, send `Idempotency-Key` and `X-Flash-Generation` (from the activity view) to `POST /api/v1/flash-sales/{activity_uid}/purchase`. Persist both with the original JSON request. `202` means queued, not ordered. Query `GET /api/v1/flash-sales/requests/{request_id}` with the same user's credentials. PostgreSQL results take precedence. If `UNKNOWN`, use bounded polling and retain the original operation; do not automatically buy again under a new operation ID.
4. If Redis data is lost or invalid, admission pauses rather than blindly rewarming. As the owner or admin, call `POST /api/v1/flash-sales/{activity_uid}/recover` with the affected generation in `X-Flash-Generation`. It fences that generation, terminates requests whose evidence survives, reconciles PG and warms a new generation. A request lost before reaching PG may remain `UNKNOWN`. Old messages cannot place new orders or credit new-generation stock. Start a consumer for the new generation explicitly.
5. Use `GET /api/v1/flash-sales/{activity_uid}/reconciliation` for the PG quota, reservation, sold and listing allocation differences. All must be zero before closure or recovery. Call `POST /api/v1/flash-sales/{activity_uid}/close` to stop accepting, terminate known in-flight requests, and return remaining available stock. Retry the same close after an interruption; existing orders still follow normal pay/cancel/expiry rules.

Streams and old-generation ledgers are intentionally not automatically trimmed. Do not purge them during recovery; retention, resource sizing and production process supervision are later deployment work.

## Separate local demo gate

The retained `booktrade_demo` catalog has a separate `FLASH_SALE_DEMO_MODE=false` default.
Its opt-in additionally requires the exact `booktrade_demo` database AND role, internal
Compose `db:5432` / `redis-critical:6379/0`, exact `booktrade:demo:` prefix, no connection
URL overrides, and `FLASH_SALE_TEST_MODE=false`. It does not make the production/test
flag interchangeable. The preparation script also verifies the actual SQL identity
and non-privileged role before touching the ten existing synthetic activities.

Use `scripts/demo.ps1 FlashOn`, `FlashCheck`, `FlashOff` from the persistent local demo.
Sold-out scenes use actual Stream orders and simulated payments; no stock counter is
fabricated. Active windows/ledgers/requests are never blindly overwritten. See the
[demo runbook](demo.md) for complete commands, accounts, monitoring and shutdown.
The PG control lane remains isolated and is never a production fallback.

Public activity GETs now include the public listing/book/seller context and a database
`server_time` in one joined SELECT. They are `no-store`. Creation/management responses
retain their existing shape. The Vue clock advances monotonically from server time;
public stock refreshes every 15 seconds and is not a reservation guarantee.

## Correctness run and PG control

In the dedicated `booktrade` environment with `.env.test` and the local service forwarding active:

```bash
conda run -n booktrade python -m dotenv -f .env.test run -- python -m pytest -q tests/test_flash_acceptance.py tests/test_flash_inventory.py tests/test_flash_stream.py tests/test_flash_recovery.py tests/test_outbox.py tests/test_outbox_business.py
```

The acceptance test seeds and cleans up 10,000 distinct verified buyers, issues authenticated ASGI requests concurrently, and checks committed PostgreSQL orders, Stream pending entries, inventory and duplicate handling separately from HTTP admissions.

Create a separate test activity with `admission_mode: PG_TEST` to use `POST /api/v1/flash-sales/{activity_uid}/purchase/pg`. Its activity can be activated without warming a Redis Stream. Both routes use the same PostgreSQL order and inventory rules; the PG control waits for the transaction instead of returning `202`. One activity cannot use both lanes, and the PG lane is unavailable outside the isolated test/demo gate.

`python -m benchmarks.flash_load --help` lists the local HTTP driver for later experiments. Pass an already activated isolated activity and a local file of short-lived synthetic buyer tokens, one per line. Use a fresh equivalent activity per run and `--pg` for the PG control. The driver only counts HTTP outcomes; separately measure committed orders and settlement, and do not report a `202` as completed-order throughput.
