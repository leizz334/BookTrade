# WSL Docker Compose deployment

Keep the existing Windows `.env` and volumes untouched. Run Compose from the repo in WSL (use your authorized Docker account). Copy `.env.compose.example` to a new untracked `.env.compose.local` and generate distinct URL-safe secret values for `POSTGRES_PASSWORD` and `JWT_SECRET`. Set SMTP settings explicitly if you intend to deliver real email; defaults only address the app container's local loopback. `PUBLIC_BASE_URL` should point at the public app host when enabled.

```sh
docker compose -p booktrade-local --env-file .env.compose.local up --build --wait
docker compose -p booktrade-local --env-file .env.compose.local ps -a
curl --fail http://127.0.0.1:18080/health/ready
```

The project-local PG/Redis services do not bind host ports. Compose DNS replaces manual PG/Redis forwarding for this topology. Run the HTTP check in WSL if Windows localhost forwarding is unavailable. Existing Windows `.env.test` continues to use its original proxy and isolated endpoints; do not repoint it at these containers.

PostgreSQL health gates a one-shot Alembic migration; only a successful migration and healthy critical Redis start the API, Worker and Dispatcher. Beat runs separately as a single named container; do not start an additional Beat with Worker `-B`. `--profile flash-test` starts an isolated Stream watcher only when `FLASH_SALE_TEST_MODE=true`, both PG name and role are `booktrade_test`, critical Redis uses DB 15, and the prefix begins `booktrade:test:`. Default deployment leaves flash writes disabled.

The cache Redis is disposable (`allkeys-lru`, no persistence); the critical instance carries revocations, throttling, flash state and the Celery broker/results (`noeviction`, AOF every second, dedicated volume). Cache failure is a bounded degradation, so it does not gate API readiness. Critical Redis loss makes readiness fail and auth fails closed. AOF is not a zero-loss promise. Monitor/increase reserved memory before enabling real workloads.

Use `docker compose ... stop` to preserve all volumes; do not use `down -v`. Worker uses Celery warm shutdown; Dispatcher and Stream watcher stop taking new work on SIGTERM and finish their current unit. Pending messages still recover via the existing leases/receipt deadlines. Each background deployment here uses one PG connection per loop/task; see `docs/performance/BT2-M3-SQL.md` for the aggregate budget.

For critical Redis maintenance, after the broker is healthy, explicitly restart `worker` with `docker compose ... restart worker`. In this tested Celery/Kombu version the worker can reconnect without draining after a broker restart; a health message alone is not recovery. The verified sequence drained the broker and completed a fresh Outbox event. API/Beat/Dispatcher do not need a restart for this sequence.
