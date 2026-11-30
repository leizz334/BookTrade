# WSL Docker Compose deployment

For the retained 300-book local demo, use the [demo runbook](demo.md): it reuses the fixed worktree/volumes with the separate `booktrade_demo` role/database, lightweight static frontend, optional monitoring overlay and independent opt-in demo gate. The generic deployment commands below do not initialize that catalog.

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

The tested Celery/Kombu versions can reconnect without draining after a broker restart. The Compose Worker now has a true-consumption probe and bounded subprocess recovery (see `docs/operations/observability.md`). If automated recovery is exhausted, investigate broker and backlog, then explicitly restart just `worker` with the same Compose project arguments. Verify consumption, not only a connection log.

## Nginx and replica scaling

Use `up --build --wait --scale web=2` for two API processes. Only Nginx publishes the loopback HTTP port. It resolves the shared `web` service through Docker DNS, retries eligible gateway/transport failures on a second peer, caps request bodies at 128 KiB, and limits each observed peer to 80 requests/s with burst 40. It replaces forwarded headers; Uvicorn only accepts them from `PROXY_ADDRESS` on the edge network. If the subnet conflicts, change `PROXY_SUBNET`, `PROXY_DYNAMIC_RANGE`, and `PROXY_ADDRESS` together; the trusted address must lie outside the dynamic range. For HTTPS, use an environment-specific Nginx config with TLS certificates mounted read-only (never commit them), configure `API_TRUSTED_HOSTS` as a JSON hostname list and set `PUBLIC_BASE_URL`. The tested local binding is HTTP on loopback only. Do not publish a flash-test stack.

Only retry writes using the same operation key and body. A stopped API replica is different from an unreachable Nginx, PostgreSQL, or critical Redis; this topology does not provide HA for those single services. Two API replicas have an aggregate eight concurrent cache origins by default, plus the full PG budget in `docs/performance/BT2-M3-SQL.md`. Blocked detail reads carry a transaction-local PostgreSQL statement deadline as well as the application deadline, to avoid slow client-side cancellation while holding an origin slot.

For a disposable flash-test Compose project only, use these live probes (replace the `...` with the project and env-file arguments):

```sh
docker compose ... exec -T web python - < scripts/compose_outbox_smoke.py
docker compose ... exec -T web python - < scripts/compose_nginx_smoke.py
# Optional ingress and health samples:
docker compose ... exec -T -e SMOKE_MODE=ingress web python - < scripts/compose_nginx_smoke.py
docker compose ... exec -T -e SMOKE_MODE=health web python - < scripts/compose_nginx_smoke.py
# Only while the isolated cache service is intentionally stopped:
docker compose ... exec -T -e SMOKE_MODE=cache-offline web python - < scripts/compose_nginx_smoke.py
```

In the isolated WSL acceptance, the two replicas both appeared in Nginx access logs. The 72-request local ingress sample returned 43 HTTP 200 and 29 HTTP 429; a 128 KiB + 1 byte body got 413. The two-replica transaction run sampled a peak of 18 PG connections including the sampler (application budget 25). With cache Redis stopped and book reads blocked by a test-only table lock, all 24 concurrent misses returned the expected 503; after unlocking, a missing book returned 404 and readiness recovered while cache was still stopped. The overload sample observed seven PG connections including diagnostic connections. Bounded DNS retries prevent lookups for an absent cache service from monopolizing resolver threads. After stopping just one API replica, 20/20 loopback requests remained HTTP 200. Warm health probes were 2.573 ms median on two replicas and 1.659 ms on the survivor (24 sequential requests per sample, not a throughput comparison).
