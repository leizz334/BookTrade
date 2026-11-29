# Book detail cache and discovery

The public detail route uses Cache-Aside. Positive entries expire after 105–135 seconds and missing book IDs after 10 seconds. The Redis lease token fences stale fills. Book, review, and tag mutations keep the M1 transactional Outbox invalidation and an immediate post-commit deletion of the value and lease. A delayed invalidation never writes an old value.

A worker allows at most four concurrent PostgreSQL detail loads by default (`BOOK_DETAIL_ORIGIN_LIMIT`); excess misses fail immediately with HTTP 503 and `Retry-After: 1`. Hits do not acquire a PostgreSQL connection. `BOOK_DETAIL_ORIGIN_TIMEOUT_SECONDS` defaults to 0.75 s for the origin work (plus cancellation/cleanup if needed); the session returns its connection before Redis fill. This is a per-process budget, not a global pool limit. Budget the sum of replicas, ordinary traffic and workers before deployment. Authentication's existing fail-closed path is unchanged.

Isolated M2-T1 sample (real PG/Redis, in-process HTTP): 30 requests per mode. Direct PG: 90 SELECTs, p95 8.797 ms; hot cache: 30 hits, 0 SELECTs, p95 2.345 ms; forced cold: 90 SELECTs, p95 12.369 ms. A distinct-ID burst with Redis disconnected and four intentionally held PG loads performed only four SELECTs (4×404, 24×503, peak 4 PG checkouts, mixed p95/p99 374.38/374.61 ms). These are diagnostic scenarios, not production throughput claims. Keep short negative TTL and leases; no evidence here warrants a Bloom filter or logical expiry. Full performance matrix stays in M5.

```bash
conda run -n booktrade python -m dotenv -f .env.test run -- python -m pytest -q -rP tests/test_book_cache_resilience.py tests/test_book_cache_budget.py
```

## Rankings and favorites

`GET /api/v1/books/popular?window=day|week&limit=20` ranks qualifying detail views in a UTC calendar day or a UTC Monday-to-Monday week. One score per book per server-observed network peer is allowed for 10 minutes in a UTC day, and each peer can add at most 20 scores per 10-minute quota. The peer is HMACed; forwarded headers and visitor cookies do not independently identify new scorers. Shared IPs can undercount and these limits are not a distributed bot defense. A Redis Lua invocation updates both ZSets; keys expire two days after the relevant window ends. The API returns up to 50 live books from the first 250 candidates, skipping malformed or deleted IDs with one batch of book/review/tag reads. An outage returns `available: false`, not a fabricated zero-traffic claim.

`PUT /api/v1/favorites/{book_uid}` and `DELETE /api/v1/favorites/{book_uid}` are idempotent; `GET /api/v1/favorites/?page=1&page_size=20` is scoped to the current authenticated user. PostgreSQL alone stores favorites, with a composite primary key and cascade cleanup when an account or book is deleted. No Redis Set is needed for this API. A cache/ranking outage does not affect favorites; if Redis auth revocation checks are unavailable, protected routes still fail closed until auth recovers.
