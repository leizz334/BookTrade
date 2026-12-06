# BookTrade BT3 Formal Performance & Stability Benchmark Report

## 1. Executive Summary

This report documents the formal controlled performance comparison between the **BookTrade Monolith release baseline (`47f063f`)** and the **BT3 Four-Service Microservices Architecture (`auth`, `catalog`, `inventory`, `order`)** on the same single-host WSL2 (`Ubuntu-24.04`) Docker Engine environment.

All six formal experiment groups (**E1–E6**) and the **M5 paired optimization re-verification** were executed with **`n = 3` independent trials per configuration**, unified business semantics, identical dataset cardinality (`300` books, `600` listings, `50`–`1,000` fixture accounts), explicit warmup passes, and isolated host execution (no concurrent frontend builds or competing benchmarks). Raw trial outputs, per-request CSVs, and Locust statistics are archived under [`docs/performance/bt3-m6-raw/`](bt3-m6-raw/).

### Key Architectural Conclusions

1. **Microservices do NOT outperform a monolith on single-row ACID transactions or uniform equal-budget throughput**:
   - Under **equal 4-process API compute (`4 × Uvicorn` workers, `640 MiB` total API RAM, OTel off)**, `47f063f` Monolith achieves **`226.58 HTTP RPS`** (`p50 = 22 ms`) vs BT3's **`151.90 HTTP RPS`** (`p50 = 59 ms`, **`-33.0%`**) because 4 homogeneous monolith workers pool capacity across any endpoint, whereas 4 domain-partitioned microservices bottleneck on whichever domain (`catalog-api` at ~50% CPU) receives the heaviest traffic share.
   - Under **equal 1.0-vCPU total API cap (`4 × 0.25 CPU` vs `1 × 1.0 CPU`)**, partitioning one core into four `0.25`-vCPU Python event loops causes severe CFS throttling (`29.18 RPS`, `p50 = 470 ms`, `0.74%` `503`) compared to a single `1.0`-vCPU monolith worker (`76.25 RPS`, `p50 = 120 ms`, `0.0%` errors).
   - For **sustained ordinary order create + read + pay (E3a)**, Monolith single-database ACID transactions achieve **`25.47` paid orders/s** (`p50 = 150 ms`) vs BT3 Persist-First Saga + Outbox/Inbox settlement at **`7.13` paid orders/s** (`p50 = 360 ms`, `0.81 s` post-window settlement drain) — a **`3.57×` local-transaction advantage**.
2. **Microservices win decisively on fault blast-radius isolation, broker-outage payment resilience, targeted hotspot scale-out, and zero-Auth-RPC flash ingress**:
   - **Fault Isolation (E6)**: Stopping Monolith `web` drops availability across Books, Market, and Orders to **`0.0%`**. Stopping BT3 `catalog-api` drops `/api/v1/books` to `0.0%` while `/api/v1/listings` (served from `inventory_db` local read projections), `/api/v1/orders/me`, and `POST /api/v1/orders` maintain **`100.0%` availability**. Stopping `rabbitmq` mid-checkout preserves **`100.0%` `200 OK` Payment Pivot** commits via `order_db` transactional Outbox, draining asynchronously once the broker recovers.
   - **Targeted Hotspot Scaling (E5)**: Scaling **only `catalog-api` (`1 -> 2` replicas)** lifts read-hotspot throughput by **`+80.8%`** (`117.92 -> 213.24 RPS`, `p50` `120 -> 60 ms`) while adding just one `~87 MiB` container; scaling `inventory-api` + `order-api` (`1 -> 2`) lifts Saga order TPS by **`+40.7%`** (`12.10 -> 17.02 orders/s`). Conversely, blindly scaling all 4 services `2×` on a single host degrades read RPS to `102.96 RPS` due to CPU scheduling contention.
   - **Sustained Flash Ingress & Zero Auth RPC (E4)**: Under `300` concurrent buyers / `300` quota, BT3 achieves **`88.54 HTTP RPS`** and **`42.95` `202 Accepted/s`** (`+32.5%` admission rate over Monolith `1× web` at `32.41` `202/s`), with **`0` internal Auth RPC calls** (local Ed25519 + Redis state verification) and `0` stock/order reconciliation drift, while downstream cross-service `inventory -> RabbitMQ -> order -> RabbitMQ -> inventory` persistence settles at **`17.55` PG orders/s** vs Monolith's direct Stream-to-PG **`28.20` PG orders/s**.

---

## 2. Testbed, Methodology & Fairness Controls

| Dimension | Specification |
| --- | --- |
| **Host Environment** | Windows + WSL2 (`Ubuntu-24.04`), Linux Docker Engine (isolated bridge networks, resource cgroups v2) |
| **Monolith Baseline** | Git commit `47f063fbd25d38f632bd9702ff94d8e5803613dd` (`main`), PostgreSQL 16 (`booktrade`), `redis-critical` + `redis-cache`, Nginx gateway |
| **Microservices Target** | BT3 final 4-service stack (`auth`, `catalog`, `inventory`, `order`), PostgreSQL 16 (`auth_db`, `catalog_db`, `inventory_db`, `order_db` with zero cross-DB privileges), `redis-critical` + `redis-cache`, RabbitMQ `3.13`, Nginx gateway |
| **Dataset & Semantics** | `300` books, `600` active listings, identical Ed25519/JWT Bearer validation + Redis token revocation checks, identical business validation rules |
| **Load Harness** | Reused [`benchmarks/locustfile.py`](../../benchmarks/locustfile.py), [`benchmarks/load_contracts.py`](../../benchmarks/load_contracts.py), and orchestrator [`benchmarks/bt3_matrix.py`](../../benchmarks/bt3_matrix.py) |
| **Repetition & Reporting** | `3` warmup-preceded trials per scenario; tables report **median** and **`[min, max]`** across trials |
| **Redis Hygiene** | Scoped Lua `SCAN` + `DEL` on `booktrade:*` test prefixes between trials (`FLUSHDB`/`FLUSHALL` strictly prohibited) |

---

## 3. Verification of M5 Resource & Drain Optimizations

Before running E1–E6, M5's three core resource claims were re-audited via paired trials ([`m5-optimization-recheck.json`](bt3-m6-raw/m5-optimization-recheck.json)):

| Metric | M5 As-Shipped (`rabbitmq-diagnostics -q ping` @ 5s) | M6 Hardened (`nc -z 127.0.0.1 5672` @ 10s) | Delta / Verdict |
| --- | --- | --- | --- |
| **RabbitMQ `beam.smp` Daemon CPU** | `0.33%` `[0.33%, 0.49%]` | `0.49%` `[0.49%, 0.65%]` | M5's `aio_pika` reconnect fix genuinely eliminated broker daemon spin |
| **RabbitMQ Container Cgroup CPU** | **`57.77%`** `[50.55%, 60.20%]` | **`1.50%`** `[1.40%, 2.02%]` | **`-97.4%`** (eliminated 5s Elixir CLI VM cold-boot in healthcheck) |
| **`auth-worker` Steady RSS (`224 MiB` cap)** | — | **`160.51 MiB`** `[159.96, 161.06]` (`71.7%` of cap) | Peak `172.66 MiB`; zero monotonic RSS growth across waves |
| **Continuous 180-Event Auth Outbox Drain** (`120 LOCAL_CELERY + 60 RABBITMQ`) | M5 reported `37.34s` across `3×60` waves *including inter-wave sleeps* | **`2.521s`** `[2.401s, 2.647s]` (**`71.4 events/s`**) | True continuous drain is `~0.84s` per 60 events; `auth_db` peak conns `4–5` |

---

## 4. Formal Experiment Results (E1–E6)

### E1 — Overall Architecture Overhead (Default vs Equal Resource Budget)

Workload: `16` concurrent users executing mixed authenticated reads (`40%` `/api/v1/books` search, `30%` `/api/v1/books/{uid}` hot detail, `20%` `/api/v1/listings`, `10%` `/api/v1/orders/me`).

| Configuration | API Compute / Memory Budget | HTTP RPS (Median `[Min, Max]`) | P50 (ms) | P95 (ms) | P99 (ms) | Error % | Total CPU % | Total RSS (MiB) | PG App Conns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| **Monolith Default (`1× web`)** | `1` API proc / `256 MiB` API (`9` containers) | `76.25` `[67.64, 81.63]` | `120` `[110, 120]` | `650` `[410, 790]` | `1200` `[1100, 1300]` | `0.00%` | `81.1%` | `663.9` | `9` |
| **BT3 Default (`4× APIs`, OTel ON)** | `4` API procs / `1024 MiB` API (`13` core containers) | `110.10` `[107.29, 135.99]` | `86` `[67, 87]` | `340` `[250, 500]` | `830` `[780, 1000]` | `0.00%` | `180.8%` | `954.4` | `20` |
| **Monolith Equal-4-Process (`4× web`)** | `4` API procs / `640 MiB` API (`OTel OFF`) | **`226.58`** `[177.12, 253.66]` | **`22`** `[22, 27]` | **`200`** `[140, 270]` | `810` `[630, 1300]` | `0.00%` | `192.8%` | `950.1` | `20` |
| **BT3 Equal-4-Process (`4× APIs`)** | `4` API procs / `640 MiB` API (`OTel OFF`) | `151.90` `[145.90, 160.51]` | `59` `[47, 61]` | `270` `[210, 270]` | `810` `[700, 910]` | `0.00%` | `164.5%` | `946.2` | `20` |
| **BT3 Equal-1-Core Cap (`4 × 0.25 CPU`)** | `1.0` vCPU total split `4×0.25` (`OTel OFF`) | `29.18` `[27.42, 30.17]` | `470` `[370, 490]` | `1600` `[1300, 1700]` | `2000` `[1800, 2300]` | `0.74%` `[0.65, 2.03]` | `89.4%` | `944.8` | `20` |

**Analysis**:
- Comparing **Default** deployments alone creates an illusion that BT3 is `+44.4%` faster (`110.10` vs `76.25 RPS`), because BT3 runs `4` Uvicorn processes vs Monolith's `1`.
- Under **Equal-4-Process** fairness, Monolith (`226.58 RPS`) outperforms BT3 (`151.90 RPS`) because `70%` of E1 traffic hits Catalog (`books` + `detail`), saturating BT3's single `catalog-api` worker while `auth-api` and `order-api` sit lightly utilized. Enabling OTel tracing (`110.10` vs `151.90 RPS`) accounts for `~27.5%` observability overhead under pure high-RPS read load.

---

### E2 — Cache Hit, Direct PostgreSQL Read & Cache-Outage Origin Protection

Workload: `16` concurrent users reading `/api/v1/books/{uid}` across (a) warmed `redis-cache`, (b) bypassed/cold cache hitting PostgreSQL directly, and (c) `redis-cache` container stopped to verify fail-open origin protection without cascading `500`s.

| Sub-Scenario | Architecture | HTTP RPS (Median `[Min, Max]`) | P50 (ms) | P95 (ms) | P99 (ms) | Error % | DB CPU % | PG App Conns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| **E2a Warm Cache Hit** | Monolith (`1× web`) | `258.05` `[210.00, 266.46]` | `21` `[18, 22]` | `72` `[47, 78]` | `390` `[120, 980]` | `0.00%` `[0.00, 0.49]` | `2.89%` | `8` |
| **E2a Warm Cache Hit** | BT3 (`catalog-api`) | `262.12` `[252.28, 268.89]` | `20` `[18, 21]` | `62` `[47, 81]` | `91` `[91, 100]` | `0.00%` | `0.68%` | `15` |
| **E2b PG Direct (Cold)** | Monolith (`1× web`) | `113.19` `[107.52, 180.64]` | `93` `[41, 100]` | `170` `[130, 260]` | `930` `[200, 1000]` | `0.00%` | `21.40%` | `9` |
| **E2b PG Direct (Cold)** | BT3 (`catalog-api`) | `220.81` `[197.67, 221.55]` | `25` `[24, 35]` | `120` `[110, 150]` | `870` `[830, 940]` | `0.00%` | `26.85%` | `16` |
| **E2c `redis-cache` Stopped** | Monolith (`1× web`) | `82.25` `[81.80, 83.58]` | `220` `[220, 220]` | `1000` `[950, 1100]` | `1200` `[1100, 1300]` | `0.00%` | `24.10%` | `9` |
| **E2c `redis-cache` Stopped** | BT3 (`catalog-api`) | `83.26` `[82.39, 83.99]` | `220` `[210, 240]` | `950` `[860, 1100]` | `1100` `[1100, 1200]` | `0.00%` | `23.60%` | `16` |

**Analysis**: Both stacks degrade gracefully (`0.00%` HTTP `5xx`) when `redis-cache` is down, bounding origin fallback via short Redis connect timeouts and SQLAlchemy connection pools (`pool_size=8, max_overflow=4` on `catalog-api`). Under cold PG direct reads (E2b), BT3 `catalog-api` benefits from dedicated slim `catalog_db` schemas without monolith join/middleware overhead (`220.81` vs `113.19 RPS`).

---

### E3 — Local ACID Transaction vs Persist-First Saga Ordinary Trading

Separated strictly into **sustained full-lifecycle throughput (E3a)**, **finite-stock contention race (E3b)**, and **upstream-stall `202` timeout fallback & convergence (E3c)**.

| Sub-Scenario | Architecture | HTTP RPS (Median `[Min, Max]`) | Authoritative Paid/Created Order TPS | P50 (ms) | P95 (ms) | P99 (ms) | Post-Window Backlog Drain | Conservation / Outcome |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| **E3a Sustained Create+Get+Pay** (`12` buyers, abundant listings) | Monolith Local TX | **`80.68`** `[78.89, 84.78]` | **`25.47`** `[24.12, 25.62]` paid/s | **`150`** `[140, 150]` | **`420`** `[390, 530]` | **`700`** `[690, 700]` | `0.00 s` (in-TX) | `0` oversell, `0` HTTP `5xx` |
| **E3a Sustained Create+Get+Pay** (`12` buyers, abundant listings) | BT3 Saga + Outbox | `28.38` `[24.53, 32.80]` | `7.13` `[6.16, 8.74]` paid/s | `360` `[330, 480]` | `1500` `[1500, 2100]` | `2100` `[1900, 2300]` | `0.81 s` `[0.78, 1.41]` | `0` oversell, `0` dangling res, `0` DLQ |
| **E3b Finite-Stock Race** (`100` buyers -> `10` listings × `1` stock) | Monolith `FOR UPDATE` | `97.03` `[62.65, 108.77]` | Exact `10` orders (`90` `409`) | `780` `[670, 1300]` | `990` `[880, 1600]` | `1000` `[890, 1600]` | `0.00 s` | Exact `10` `201` + `90` `409`, `0` oversell |
| **E3b Finite-Stock Race** (`100` buyers -> `10` listings × `1` stock) | BT3 Sync Reserve | `82.47` `[46.06, 84.52]` | Exact `10` orders (`90` `409`) | `780` `[770, 1700]` | `1100` `[1100, 2100]` | `1100` `[1100, 2100]` | `0.00 s` | Exact `10` `201` + `90` `409`, `0` oversell |
| **E3c Inventory Pause Timeout** (`inventory-api` paused mid-call) | BT3 Persist-First `202` | — | `202` fallback in **`0.37 s`** `[0.29, 2.00]` | — | — | — | **`2.22 s`** `[2.04, 2.34]` | `100%` `RESERVING` orders converge after unpause |

**Analysis**: Every ordinary Saga checkout in BT3 executes: (1) `order_db` `RESERVING` commit, (2) signed internal HTTPX `POST /internal/v1/inventory/reservations` (`inventory_db` commit), (3) `order_db` `PENDING_PAYMENT` commit, (4) `order_db` Payment Pivot (`PAID` + Outbox `inventory.commit_reservation.v1`), and (5) RabbitMQ relay -> `inventory-worker` Inbox commit -> reply -> `order-worker` Inbox `COMPLETED`. That `5`-transaction pipeline explains the **`3.57×` lower sustained TPS** (`7.13` vs `25.47` paid/s) while unlocking independent database ownership and `202` timeout resilience (`2.22 s` automatic convergence when `inventory-api` unpauses).

---

### E4 — High-Concurrency Flash Sale (Sold-Out Burst vs Sustained Throughput)

Separated into **E4a Sold-Out Contention (`1,000` distinct buyers competing for `100` quota)** and **E4b Sustained Flash Admission (`300` distinct buyers competing for `300` quota)**. Note: HTTP `503` reflects Nginx/rate-gate excess burst shedding, while `409` reflects post-sold-out rejection; every `202 Accepted` admission is tracked end-to-end to PostgreSQL order creation.

| Sub-Scenario | Architecture | HTTP RPS (Median `[Min, Max]`) | `202` Admit Rate (`/s`) | Authoritative PG Order TPS | HTTP P50 / P95 / P99 (ms) | E2E Order P50 / P95 / P99 (ms) | Shed `503` % | Auth RPC | Total CPU / RSS | Conservation Diff |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| **E4a Sold-Out (`1000 -> 100`)** | Monolith (`47f063f`) | `117.38` `[101.28, 145.70]` | `11.74` `[10.13, 14.57]` | **`33.96`** `[33.26, 35.94]` | `116 / 526 / 751` | `1077 / 1498 / 1539` | `61.5%` | `0` | `149.0%` / `679 MiB` | `0` (`100` `202` = `100` orders) |
| **E4a Sold-Out (`1000 -> 100`)** | BT3 (`inventory` -> MQ -> `order`) | `102.83` `[92.92, 105.28]` | `10.28` `[9.29, 10.53]` | `14.46` `[12.61, 16.03]` | `164 / 584 / 1090` | `3293 / 5573 / 5604` | `46.5%` | **`0`** | `317.5%` / `920 MiB` | `0` (`100` `202` = `100` orders) |
| **E4b Sustained (`300 -> 300`)** | Monolith (`47f063f`) | `61.93` `[60.10, 96.82]` | `32.41` `[28.85, 45.18]` | **`28.20`** `[25.34, 32.83]` | `205 / 898 / 1190` | `1408 / 1992 / 2079` | `52.0%` | `0` | `171.4%` / `678 MiB` | `0` (`100%` `202` committed) |
| **E4b Sustained (`300 -> 300`)** | BT3 (`inventory` -> MQ -> `order`) | **`88.54`** `[87.82, 92.70]` | **`42.95`** `[33.67, 46.63]` | `17.55` `[17.50, 18.20]` | `206 / 670 / 1317` | `3797 / 5097 / 5530` | `47.3%` | **`0`** | `298.2%` / `936 MiB` | `0` (`100%` `202` committed) |

**Analysis**:
- In **E4b Sustained**, BT3's dedicated `inventory-api` + local Ed25519 JWT verification admits **`+32.5%` more `202` flash reservations per second** (`42.95/s` vs `32.41/s`) with **`0` Auth RPC calls**.
- Downstream **PG Order TPS** is `28.20–33.96/s` in Monolith vs `14.46–17.55/s` (E2E `p50` `3.3–3.8 s` vs `1.1–1.4 s`) in BT3 because Monolith's `stream` consumer writes `orders` + `listings` directly in one `booktrade` DB transaction, whereas BT3 executes `inventory-worker` Stream claim -> `inventory_db` reservation + Outbox -> RabbitMQ `flash.stock_reserved.v1` -> `order-worker` Inbox + `order_db` order + Outbox -> RabbitMQ `flash.order_created.v1` -> `inventory-worker` Inbox + Redis terminal status cache.
- Separately, the full **`10,000`-buyer / `100`-quota** acceptance test (`tests/bt3/test_m4_t3_flash_recovery_and_10k_acceptance.py`) re-verified exact `100` `202` admissions, `100` `PENDING_PAYMENT` orders, `0` oversell, `0` duplicate buyer orders, and `diff = 0` across all 6 conservation invariants.

---

### E5 — Monolith Whole-App Scale-Out vs Microservices Hotspot Scale-Out

| Workload | Scaling Topology | HTTP RPS (Median `[Min, Max]`) | Authoritative Order TPS | P50 (ms) | P95 (ms) | P99 (ms) | Incremental API Containers Added |
| --- | --- | --- | --- | --- | --- | --- | --- |
| **E5a Read Hotspot** (`24` users: Catalog + Detail) | Monolith `web=1` | `127.74` `[110.35, 136.48]` | — | `120` `[110, 140]` | `420` `[360, 590]` | `900` `[880, 950]` | Baseline (`1` full monolith) |
| **E5a Read Hotspot** (`24` users: Catalog + Detail) | Monolith `web=2` | `242.17` `[196.88, 244.06]` (**`+89.6%`**) | — | `62` `[59, 64]` | `260` `[250, 370]` | `1000` `[990, 1100]` | `+1` full monolith (`~92 MiB`, full ORM/routes) |
| **E5a Read Hotspot** (`24` users: Catalog + Detail) | BT3 `1×` all services | `117.92` `[77.83, 164.19]` | — | `120` `[110, 220]` | `660` `[270, 690]` | `780` `[660, 850]` | Baseline (`4` domain APIs) |
| **E5a Read Hotspot** (`24` users: Catalog + Detail) | **BT3 `catalog-api=2` ONLY** | **`213.24`** `[119.56, 272.89]` (**`+80.8%`**) | — | **`60`** `[50, 66]` | **`370`** `[310, 1300]` | `800` `[720, 2300]` | **`+1` slim `catalog-api` (`~86 MiB`, `+4` PG pool)** |
| **E5a Read Hotspot** (`24` users: Catalog + Detail) | BT3 `2×` ALL 4 services | `102.96` `[9.26, 178.32]` (**`-12.7%`**) | — | `98` `[78, 2800]` | `1200` `[390, 2800]` | `1900` `[960, 2900]` | `+4` API containers (host CPU contention!) |
| **E5b Trade Hotspot** (`16` users: Create + Get) | Monolith `web=1 -> 2` | `59.86 -> 94.10` (`+57.2%`) | `16.52 -> 24.72` (**`+49.6%`**) | `310 -> 190` | `980 -> 850` | `1100 -> 1100` | `+1` full monolith |
| **E5b Trade Hotspot** (`16` users: Create + Get) | **BT3 `inventory+order=2` ONLY** | `39.30 -> 54.64` (`+39.0%`) | `12.10 -> 17.02` (**`+40.7%`**) | `450 -> 320` | `1300 -> 1200` | `1500 -> 1600` | `+1 inventory-api` + `+1 order-api` (`auth`/`catalog` untouched) |

---

### E6 — Fault Isolation Blast Radius & Recovery Time

| Fault Scenario | Books Search `/api/v1/books` | Market `/api/v1/listings` | Order History `/api/v1/orders/me` | Order Create / Pay | Post-Restart Recovery / Drain Time |
| --- | --- | --- | --- | --- | --- |
| **Monolith `web` Container Stopped** | `0.0%` (`502/503`) | `0.0%` (`502/503`) | `0.0%` (`502/503`) | `0.0%` (`502/503`) | **`3.83 s`** `[3.46, 3.91]` |
| **BT3 `catalog-api` Container Stopped** | `0.0%` (`502/503`) | **`100.0%` (`200 OK`)** | **`100.0%` (`200 OK`)** | **`100.0%` (`201 Created`)** | **`3.27 s`** `[3.15, 4.21]` |
| **BT3 `rabbitmq` Stopped During Payment Pivot** | `100.0%` (`200 OK`) | `100.0%` (`200 OK`) | `100.0%` (`200 OK`) | **`100.0%` (`200 OK` `PAID`)** | **`32.63 s`** `[17.97, 33.70]` (broker boot + full settlement drain, `0` lost events) |

---

## 5. Resource Peaks, Connection Budget & Post-Suite Reconciliation

- **PostgreSQL Connection Budget**: Across all E1–E6 runs, peak PostgreSQL application connections were **`20–21`** (default `1×` topology) and **`28`** (`2×` scaled topology), strictly below the `44`-connection configured application pool budget and PostgreSQL `max_connections = 150`. Steady idle application connections returned to **`11`**.
- **Container RSS Headroom**: All 13 core + 4 observability containers remained strictly within cgroup memory limits (`gateway` `~12 MiB / 128 MiB`, `*-api` `75–101 MiB / 256 MiB`, `catalog/inventory/order-worker` `76–87 MiB / 192 MiB`, `auth-worker` `154–173 MiB / 224 MiB`, `rabbitmq` `128–131 MiB / 384 MiB`).
- **Final Post-Benchmark Reconciliation**:
  - `python -m services.inventory.projections_cli reconcile`: `{"ok": true}` (`diff = 0` on book and seller projections).
  - `python -m services.order.reconcile_cli reconcile`: `{"ok": true, "discrepancy_count": 0, "dangling_reservations_count": 0, "blocked_sagas": 0, "pending_settlements": 0}`.
  - RabbitMQ 5 active + 5 DLQ queues: **`0` ready / `0` unacked / `0` dead-lettered messages**.
