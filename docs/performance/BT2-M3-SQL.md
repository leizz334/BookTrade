# M3 SQL and connection budget

On PostgreSQL 16 using the isolated `booktrade_test` account, `benchmarks.transaction_sql` created connection-local copies with 100,000 synthetic rows per table and existing indexes, then ran five `EXPLAIN (ANALYZE, BUFFERS)` samples per query. No permanent rows or indexes were touched. Median execution times (ms): catalog first 0.033 / offset 10,000 1.628; order list 0.144; expiry scan 0.087; flash request lookup 0.031; flash buyer uniqueness lookup 0.035. Existing ordered and PK/unique indexes served these paths. Deep offset costs more (701 local hits vs 4), but this sample does not justify breaking the pagination contract or adding new indexes.

Forced PostgreSQL generic prepared plan, same Outbox rows and SKIP LOCKED semantics: parameterized state filter 24.844 ms, scan/sort and 99,801 rows rejected; fixed state predicate 0.058 ms using the existing partial index, third repetition 3 local hits vs 1 hit/1,334 reads. This is a skewed synthetic backlog, not a throughput or improvement guarantee for custom plans. The fixed SQL is derived from internal state constants, never request data.

Twelve authenticated favorites reads with an owned book and review: default eager account relations 72 SELECTs / 235.15 ms total; identity-only account lookup 24 SELECTs / 126.94 ms. `/auth/me` explicitly loads books/reviews and suppresses nested book relations not in the schema. Catalog/favorites/ranking loaders remain batched. Password hashing and synchronous mail publish are already offloaded; the dispatcher releases its short PG transaction before thread-offloaded broker publishing. No speculative thread tuning was enabled.

`DB_POOL_SIZE + DB_MAX_OVERFLOW` caps each API worker (default 5+5), checkout timeout 2 s returns a retryable 503. Detail cold paths use at most four slots per API worker; cache hits never check out PG. Target topology with two API processes: 20 API slots + 2 Celery worker task slots (each task owns at most one PG connection) + 1 serial Dispatcher + 1 serial Stream process + up to 1 migration = 25 app connections. Beat has no PG connection. Keep administration and other clients within remaining PG capacity; sum across all projects sharing that server. Do not equate Redis DBs with resource isolation.

```bash
conda run -n booktrade python -m dotenv -f .env.test run -- python -m benchmarks.transaction_sql --output transaction-plans.json
conda run -n booktrade python -m dotenv -f .env.test run -- python -m pytest -q -rP tests/test_app_query_budget.py
```

Shortcut tests and these localized measurements do not replace the M5 Locust matrix.
