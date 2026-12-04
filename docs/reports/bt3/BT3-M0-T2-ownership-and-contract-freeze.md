# BT3-M0-T2 服务所有权、V2 契约、测试映射与资源预算冻结（ADR 汇总）

> 基线提交：`main` `47f063fbd25d38f632bd9702ff94d8e5803613dd`；`BT3-M0-T1` 审计提交：`791b0f9ecc1f925566ebe27c3d1988b025136bdb`。
> 本文档冻结 `BT3-M1` 至 `BT3-M6` 的实施边界、数据归属、API/RPC/MQ 契约、失败语义、资源配额与既有 194 项后端 / 38 项前端测试迁移映射。后续里程碑如发现需调整本文档中的不变量，必须先提交证据与最小契约变更记录。

---

## 1. ADR-01：Monorepo 目录结构与独立构建边界

为同时满足 `AGENTS.md`（保留 `routes.py` / `schemas.py` / `service.py` / `models.py` 分层风格）与 `BT3`（独立 ORM `MetaData`、独立 Alembic 迁移链、修改单服务不触发其他服务镜像层失效）：

```text
libs/
  bt_common/                  # 极薄共享基础设施库（无业务 ORM 表）
    auth_verify.py            # 本地公钥 JWT 验签 + 认证 Redis 安全态检查（MGET sid/jti/user_ver）
    errors.py                 # 统一 HTTP 错误信封与异常注册
    http_client.py            # HTTPX AsyncClient 连接池、分阶段超时、服务凭证头与有界重试/熔断接口
    messaging.py              # Outbox(RABBITMQ / LOCAL_CELERY) 信封与 Inbox 去重辅助
    telemetry.py              # request_id / traceparent 上下文与 Prometheus 基础指标
services/
  auth/                       # auth-api / auth-worker, 独立 models.py + migrations/
  catalog/                    # catalog-api / catalog-worker, 独立 models.py + migrations/
  trade/                      # M1-M2 过渡服务（M3 拆分为 inventory 与 order 后下线）
  inventory/                  # M3+ inventory-api / inventory-worker, 独立 models.py + migrations/
  order/                      # M3+ order-api / order-worker, 独立 models.py + migrations/
deploy/
  bt3/                        # compose.bt3.yml, nginx-gateway.conf, postgres init (4 DB + 4 roles)
```

- **铁律**：演进过渡期保留根目录 `src/` 直至各服务切换完成并通过对照回归，严禁在 `services/*` 中反向 `import src.db.models`。各服务拥有独立 `Registry / MetaData`，Alembic `version_table` 与数据库物理隔离。

---

## 2. 数据库表、外键解耦与 Redis 命名空间归属矩阵

### 2.1 PostgreSQL 表唯一写入所有权矩阵

| 表名 | 所属数据库 / 唯一写入服务 | 核心新增/调整字段 | 移除的原跨服务外键及替代保障 |
|---|---|---|---|
| `users` | `auth_db` / **Auth** | 新增 `security_version BIGINT DEFAULT 1`、`profile_version BIGINT DEFAULT 1` | 无入站外键变化；密码/角色/验证变更递增对应版本 |
| `books` | `catalog_db` / **Catalog** | 新增 `lifecycle_status VARCHAR(12) DEFAULT 'ACTIVE'` (`ACTIVE\|DELETING`)、`catalog_version BIGINT DEFAULT 1` | 移除 `books.user_uid -> users.uid` FK；保留 `user_uid` UUID，由认证上下文保证写入者合法 |
| `tags`, `book_tags` | `catalog_db` / **Catalog** | 保持原结构与空白字符归一化唯一索引 | 同库保留 `book_tags -> books/tags` `ON DELETE CASCADE` |
| `reviews` | `catalog_db` / **Catalog** | 保持原结构 | 移除 `reviews.user_uid -> users.uid` FK；同库保留 `reviews.book_uid -> books.uid` `CASCADE` |
| `book_favorites` | `catalog_db` / **Catalog** | 保持 `(user_uid, book_uid)` 主键与分页索引 | 移除 `fk_favorites_user`；同库保留 `fk_favorites_book` `CASCADE` |
| `listings` | `inventory_db` / **Inventory**（M2：`trade_db`） | 保持 `stock`, `reserved_stock`, `flash_stock`, `price_cents`, `status` 及全部非负/容量约束 | 移除 `fk_listings_book` 与 `fk_listings_seller`；改由同库 `book_catalog_projection` 行锁 + `deletion_barrier` 强互斥保障 |
| `book_catalog_projection` *(新增)* | `inventory_db` / **Inventory**（M2：`trade_db`） | `book_uid PK`, `title`, `author`, `isbn`, `publisher`, `published_date`, `published_date_precision`, `page_count`, `language`, `description`, `cover_url`, `owner_uid`, `source_version`, `deletion_barrier`, `deleted_at` | 只读投影 + 删书屏障行锁锚点；支撑本地模糊搜索 `q`、排序分页与库存预留书名快照 |
| `seller_projection` *(新增)* | `inventory_db` / **Inventory**（M2：`trade_db`） | `user_uid PK`, `username`, `is_verified`, `source_version` | 替代 `JOIN users` 获取 `seller_username` |
| `inventory_reservations` *(M3 新增)* | `inventory_db` / **Inventory** | `reservation_id PK`, `order_uid UNIQUE`, `buyer_uid`, `listing_uid`, `activity_uid NULL`, `generation NULL`, `quantity`, `unit_price_cents`, `book_uid`, `seller_uid`, `book_title`, `status ('RESERVED'\|'COMMITTED'\|'RELEASED'\|'REJECTED')`, `cancel_tombstone BOOL` | 同库关联 `listings.uid`（及 `flash_activities.uid`）；替代原 `orders <-> listings` 同事务直改，拦截迟到预留与重复核销/返库 |
| `flash_activities` | `inventory_db` / **Inventory**（M2：`trade_db`） | 保持 `quota = available + reserved + sold + returned` 与 `generation` 约束 | 同库保留 `fk_flash_listing` |
| `flash_requests` | `inventory_db` / **Inventory**（M2：`trade_db`） | 保持 `(status='SUCCEEDED')=(order_uid IS NOT NULL)` 等约束 | 移除 `fk_flash_request_buyer` 与 `fk_flash_request_order`；`order_uid` 保留 `UNIQUE` 标量引用，经 `FlashOrderCreated` 验证写入 |
| `orders` | `order_db` / **Order**（M2：`trade_db`） | `status` 扩展支持 `'PROCESSING'\|'PENDING_PAYMENT'\|'PAID'\|'CANCELLED'\|'FAILED'`；`expires_at` 在 `PROCESSING/FAILED` 时允许 `NULL`（`PENDING_PAYMENT` 强制非空且 `> created_at`）；新增 `failure_code VARCHAR(32) NULL` | 移除 `fk_orders_buyer` 与 `fk_orders_flash_activity`；保留 `(buyer_uid, idempotency_key)` 与 `(flash_activity_uid, buyer_uid)` 唯一约束 |
| `order_items` | `order_db` / **Order**（M2：`trade_db`） | 保持不可变价格与书名快照及 `total_cents = unit_price_cents * quantity` | 移除 `fk_order_items_listing`；同库保留 `fk_order_items_order` `CASCADE` |
| `order_payments` | `order_db` / **Order**（M2：`trade_db`） | 保持 `txn_id PK`、`order_uid UNIQUE`、`amount_cents > 0` | 同库保留 `fk_order_payments_order` `CASCADE` |
| `saga_operations` *(M3 新增)* | `order_db` / **Order** | `saga_id PK`, `order_uid UNIQUE`, `reservation_id UNIQUE`, `kind`, `step`, `settlement_state ('NONE'\|'PENDING_COMMIT'\|'COMMITTED'\|'PENDING_RELEASE'\|'RELEASED'\|'BLOCKED')`, `attempts`, `next_retry_at`, `last_error` | 持久化追踪普通订单预留恢复与支付/取消后的异步库存核销终态 |
| `outbox_events` | 4 库各自独立拥有 | 新增 `channel ('RABBITMQ'\|'LOCAL_CELERY')`、`routing_key`、`published_at`；扩展状态约束支持 `PUBLISHED` | 每服务仅读写本库 Outbox |
| `inbox_messages` *(M2 新增)* | 4 库各自独立拥有 | `(consumer, message_id) PK`, `message_type`, `payload_hash`, `processed_at` | 与消费端本地业务表同事务写入去重 |

### 2.2 Redis 实例与命名空间隔离矩阵

| Redis 实例 | 淘汰与持久化策略 | 键模式（含环境前缀 `<pfx>`） | 写入者 | 读取者 | 故障语义 |
|---|---|---|---|---|---|
| `redis-critical` | `noeviction` + `appendonly yes` | `<pfx>auth:session:{sid}` / `auth:jti:{jti}` / `auth:user_ver:{uid}` | Auth | Auth, Catalog, Inventory, Order | **Fail-Closed**：不可达时所有受保护接口返 `503 AuthenticationUnavailable` |
| `redis-critical` | 同上 | `<pfx>auth:limit:v1:{scope}:{dim}:{fp}` | Auth | Auth | **Fail-Closed**：限流器不可达拒绝敏感认证请求（`503`） |
| `redis-critical` | 同上 | `<pfx>flash:{activity}:{gen}:ledger` / `:stream` | Inventory (Lua / Consumer / Outbox) | Inventory | **Fail-Closed**：不可达时抢购准入返 `503` / `UNKNOWN`，不盲目重热或返库 |
| `redis-critical` | 同上 | `<pfx>celery*` / `<pfx>worker:probe:*` | Auth / 本地 Celery | 对应 Celery Worker | 队列故障由 Outbox 租约与消费探针守护恢复 |
| `redis-cache` | `allkeys-lru`，无持久化 | `<pfx>cache:book-detail:v1:{uid}` (`:fill`) | Catalog | Catalog | **受控降级**：回源限流并发槽（4/实例）+ PG 语句超时（`600ms`），超限返 `503` |
| `redis-cache` | 同上 | `<pfx>discovery:v1:{heat}:*` / `discovery:v1:uv:*` | Catalog（独立 `CATALOG_TELEMETRY_SECRET`） | Catalog | **显式降级**：返回 `available=false`，绝不影响交易或书目读写 |

---

## 3. 网关路由、内部 RPC 与 RabbitMQ 事件冻结矩阵

### 3.1 Nginx 网关外部路径分流规则（按匹配优先级排序）

1. `location = /metrics` → `return 404;`（严禁外露监控抓取口）
2. `location ^~ /internal/` → `return 404;`（严禁外露服务间内部接口）
3. **请求头净化（全局）**：网关向后端转发前强制设置 `proxy_set_header X-Internal-Service ""; proxy_set_header X-Internal-Token "";`，防止外部伪造内部调用身份。
4. `location ^~ /api/v1/flash-sales/orders/` → **`order-api`**（M2 为 `trade-api`；精确拦截 `POST /api/v1/flash-sales/orders/{order_uid}/simulate-payment`）。
5. `location ^~ /api/v1/orders/` → **`order-api`**（M2 为 `trade-api`）。
6. `location ^~ /api/v1/listings/` 与 `location ^~ /api/v1/flash-sales/` → **`inventory-api`**（M2 为 `trade-api`）。
7. `location ^~ /api/v1/auth/` → **`auth-api`**（含 `GET/POST /logout` 与 `GET/POST /refresh_token` 兼容路由）。
8. `location ^~ /api/v1/books/`、`/api/v1/reviews/`、`/api/v1/tags/`、`/api/v1/favorites/`、`/api/v1/analytics/` → **`catalog-api`**。
9. `location = /health/live` → 网关自身存活 `200`；`location = /health/ready` → 网关就绪检查，各服务独立提供 `/internal/health/ready` 供容器健康检查与故障隔离验证（单服务停机不拖垮无关路由）。

### 3.2 服务间同步 HTTPX RPC 契约（仅限容器内网 + 服务凭证）

| 调用方向 | 方法与内部路径 | 用途与幂等性 | 超时与失败语义 |
|---|---|---|---|
| `Auth -> Catalog` | `GET /internal/v1/catalog/users/{uid}/contributions` | 为 `GET /api/v1/auth/me` 加载用户创建的 `books` 与 `reviews` 摘要（安全只读，允许 1 次重试） | 连接 `0.3s` / 读取 `1.0s`；Catalog 不可用时 `/auth/me` 返回 `503`（不伪造空列表误导用户以为数据丢失，普通登录/鉴权完全不调用此接口） |
| `Catalog -> Trade/Inventory` | `POST /internal/v1/catalog-barriers/books/{uid}/delete-check` | 删书阶段二：锁定投影行校验无 Listing 并设 `deletion_barrier=true`（按 `book_uid + catalog_version` 幂等） | 连接 `0.3s` / 读取 `1.5s`；有商品返 `409 BookHasListings`（Catalog 回退 `ACTIVE`）；超时保留 `DELETING` 返 `503` 由后台恢复 |
| `Trade/Inventory -> Catalog` | `GET /internal/v1/catalog/books/{uid}` | 新书刚创建未达投影时的上架兜底拉取（安全只读） | 连接 `0.3s` / 读取 `0.8s`；404 抛 `BookNotFound`，超时返 `503` |
| `Order -> Inventory` | `POST /internal/v1/reservations` | 普通下单步骤 2：携带稳定 `reservation_id` 同步幂等预留库存并获取价格/书名快照 | 连接 `0.3s` / 读取 `1.2s`；**禁止网络超时自动盲重试不同 ID**；超时/5xx 时 Order 保持 `PROCESSING` 返回 `202` |
| `Order -> Inventory` | `GET /internal/v1/reservations/{reservation_id}` | Saga 恢复器查询未知预留结果（安全只读） | 连接 `0.3s` / 读取 `1.0s`；404 代表未建立预留（需发取消墓碑后再结案） |
| `Any -> Auth` | `GET /internal/v1/auth/users/{uid}/status` | 高敏管理操作按需实时复核账户状态与角色（安全只读） | 连接 `0.3s` / 读取 `0.8s`；**抢购与普通高频读写严禁调用** |

### 3.3 RabbitMQ 拓扑与事件/命令契约

- **Exchange**：`bt3.events`（`topic`, durable）、`bt3.commands`（`direct`, durable）、`bt3.dlx`（`direct`, durable，绑定各队列 `*.dlq`）。
- **核心路由键与消费者**：
  1. `user.upserted.v1`（Auth 发布 → Trade/Inventory 消费更新 `seller_projection`，幂等条件 `source_version > current`）。
  2. `book.upserted.v1` / `book.deleted.v1`（Catalog 发布 → Trade/Inventory 消费更新 `book_catalog_projection`）。
  3. `inventory.commit_reservation.v1`（Order 发布 → Inventory 消费执行 `RESERVED -> COMMITTED` 核销 → 回复 `inventory.reservation_committed.v1`）。
  4. `inventory.release_reservation.v1`（Order 发布 → Inventory 消费执行 `RESERVED -> RELEASED` 返库或建立取消墓碑 → 回复 `inventory.reservation_released.v1`）。
  5. `flash.stock_reserved.v1`（Inventory Stream Consumer 发布 → Order 消费落抢购单 → 回复 `flash.order_created.v1` 或 `flash.order_rejected.v1` → Inventory 消费更新 `FlashRequest` 与 Redis 账本）。

---

## 4. 库存守恒、迁移停机条件与前端随阶段兼容契约

### 4.1 跨库库存守恒核对公式（对账差异必须严格等于 0）
对任意 `Listing L`：
1. **活动内部守恒**（`inventory_db.flash_activities`）：
   `quota == available + reserved + sold + returned`（且 `status == 'CLOSED'` 时 `available == 0`）。
2. **商品活动划拨守恒**（`inventory_db`）：
   `L.flash_stock == Σ_{A ∈ activities(L)} (A.available + A.reserved)`。
3. **预留账本与商品预留守恒**（`inventory_db`）：
   - 普通预留：`L.reserved_stock == Σ_{R ∈ reservations(L), R.activity_uid IS NULL, R.status == 'RESERVED'} R.quantity`；
   - 活动预留：对每场活动 `A`，`A.reserved == Σ_{R ∈ reservations(A), R.status == 'RESERVED'} R.quantity`。
4. **跨服务 Order ↔ Inventory 终态最终一致守恒**（静止点/收敛后）：
   - 每笔 `Order(status == 'PAID')` 唯一对应一条 `inventory_reservations(status == 'COMMITTED')` 及一条 `OrderPayment`；
   - 每笔 `Order(status == 'PENDING_PAYMENT')` 唯一对应一条 `inventory_reservations(status == 'RESERVED')`；
   - 每笔 `Order(status == 'CANCELLED')` 对应的预留记录必为 `RELEASED`（或从未成功预留的墓碑）。

### 4.2 数据迁移与回退停机红线
- **来源保护**：迁移脚本仅以只读事务或逻辑快照导出源数据，严禁修改原 `booktrade-m5-verify` / `booktrade_demo` 卷与表。
- **立即中止（Fail-Stop）条件**：若源库存在未排空的非终态 `outbox_events`、在途 `FlashRequest(PROCESSING)`、或迁移后任一表的行数、金额总和（`SUM(total_cents)` / `SUM(amount_cents)`）、库存守恒差值、投影行数不等于 0，迁移程序立即返回非零退出码并中止网关切换，严禁静默跳过或凑数改库存。
- **回退规则**：在微服务产生新交易写入前，网关切回原单体快照即无损回退；一旦微服务开放新写入，不允许直接切回旧库声称无损回滚。

### 4.3 前端随阶段最小兼容清单（不推迟至 M6）
- **`BT3-M3-T2` 同步交付**：更新 `frontend/src/api/schema.d.ts`（`OrderModel.status` 加入 `'PROCESSING' | 'FAILED'`，`item` 与 `expires_at` 兼容可空，`failure_code` 可选）、`CheckoutPanel.vue`（收到 `202 PROCESSING` 时不提前清除本地幂等键，提示“订单正在确认库存”并跳转详情页）、`OrderDetailView.vue`（对 `PROCESSING` 执行有界指数退避轮询，收敛至 `PENDING_PAYMENT` 展示支付/取消按钮，或 `FAILED` 展示明确原因后释放幂等键）。
- **`BT3-M4-T2` 同步交付**：核验 `FlashDetailView.vue` / `FlashResultPanel.vue` / `flashDisplay.ts` 对 `202 QUEUED / PROCESSING`、模拟支付路由 `/api/v1/flash-sales/orders/{uid}/simulate-payment` 及恢复错误提示的完整兼容。

---

## 5. 原有 194 项后端测试与前端测试迁移映射矩阵

| 原测试文件 / 集合 | 用例范围 | BT3 归属与迁移要求 |
|---|---|---|
| `src/tests/test_auth.py`, `tests/test_authentication.py`, `test_authorization.py`, `test_auth_compatibility.py`, `test_auth_rate_limit.py`, `test_registration.py` | 注册、登录、刷新、注销、改密、限流、RBAC、`/auth/me` | `Auth` 服务套件 + 跨服务公钥验签/Redis `user_ver` 撤销与 `/auth/me` 聚合集成测试（`M1-T2`） |
| `src/tests/test_book.py`, `tests/test_book_crud.py`, `test_book_browsing.py`, `test_book_discovery.py`, `test_book_metadata_and_tags.py`, `test_catalog_index.py`, `test_reviews.py`, `test_tags.py`, `test_book_analytics.py` | 书目 CRUD、搜索、分类、书评、标签、收藏、排行榜 ZSet、日 UV HLL | `Catalog` 服务套件；其中删书存在关联商品 `409` 及并发删书+上架升级为 `Catalog <-> Trade/Inventory` 删除屏障集成测试（`M1-T3`） |
| `tests/test_book_cache*.py`（4 个文件） | 缓存命中、负缓存、租约回源限流、缓存失效与 Redis 断连保护 | `Catalog` 服务套件原样保持全部延迟与并发槽断言（`M1-T3`） |
| `tests/test_listings.py`, `test_listing_browsing.py`, `test_listing_inventory.py` | 商品创建、改价、下架、补货、关键词 `q` 筛选排序分页 | `M2` 归 `Trade`，`M3` 归 `Inventory`；`test_listing_browsing.py` 直接验证 `book_catalog_projection` + `seller_projection` 搜索与投影同步（`M2-T2`） |
| `tests/test_outbox.py`, `test_outbox_business.py`, `test_worker_supervisor.py` | 事务 Outbox 租约、重放、邮件/失效/返库副作用、Celery 消费守护 | 扩展为 `RABBITMQ` 发布确认通道 + `LOCAL_CELERY` 副作用通道与 `Inbox` 幂等套件（`M2-T1`） |
| `tests/test_order_creation.py`, `test_order_payment.py`, `test_order_cancellation.py`, `test_order_expiry.py`, `test_order_expiry_delivery.py`, `test_order_queries.py` | 幂等下单、百并发防超卖、模拟支付签名、取消与过期竞争 | `M2` 保持 `Trade` 本地回归；`M3` 升级为 `Order <-> Inventory` 同步幂等预留 RPC + 超时 `202` Saga 恢复 + Pivot 支付集成测试（`M3-T2~T4`） |
| `tests/test_flash_inventory.py`, `test_flash_stream.py`, `test_flash_recovery.py`, `test_flash_public.py`, `test_flash_demo_gate.py`, `test_flash_browser_contract.py`, `test_flash_acceptance.py` | 活动划拨、Lua+Stream、XADD 修复、代次恢复、关闭对账、10,000 请求验收 | `M4` 升级为 `Inventory (Lua+Stream) -> RabbitMQ -> Order` 跨服务抢购套件，新增 `PREPARING(503)` vs `PROCESSING(202)` 与 Auth RPC=0 断言（`M4-T1~T3`） |
| `tests/test_app_query_budget.py`, `test_deployment_health.py`, `test_observability.py`, `test_demo_seed.py`, `test_load_contracts.py`, `tests/release/*` | SQL 预算、健康门禁、指标、幂等种子、发布与秘密扫描 | 按服务连接预算、网关健康隔离、OTel 追踪、三/四服务快照迁移对账与发布门禁持续演进保留（`M1`–`M6`） |
| `frontend/tests/*.test.ts`（38 项）+ Playwright（6 项） | 前端路由、表单、会话、下单键、抢购倒计时与端到端工作流 | `M3-T2`、`M4-T2` 增量补充 `PROCESSING` 轮询单测，`M6-T1/T2` 全量 Chromium E2E 复验 |

---

## 6. ADR-07：隔离运行栈、WSL2 资源预算与可执行验收命令

### 6.1 隔离 Compose 与资源硬上限（汇总冻结）
- **Compose 项目名**：`booktrade-bt3`（独立网络 `bt3_internal` + `bt3_edge`；独立命名卷 `bt3_pgdata`、`bt3_redis_critical`、`bt3_rabbitmq`；私有环境文件 `/home/panda/.booktrade-bt3.env` `0600` 不入库）。
- **宿主机端口**：仅网关监听 `127.0.0.1:18180`（绝不触碰 `8000`、`8001`、`5181`、`15432`、`16379`、`18080`、`18105`）。
- **内存与连接池预算**：13 个默认常驻容器 `mem_limit` 合计 **`2,224 MiB`**（在 `6.6 GiB` WSL2 中留足 `> 4.0 GiB` 余量）；单 PostgreSQL `max_connections = 150`，常态应用总连接池上限 **`44`**（扩容及迁移峰值 **`≤ 64`**），每 API 连接池获取超时 `2.0s` 超限快速返回 `503`。

### 6.2 M0 可执行核验命令与 M1 启动入口
```powershell
# 1. 发布契约与全仓秘密扫描校验（无需启动容器）
conda run -n booktrade python scripts/validate_release.py
conda run -n booktrade python scripts/release_check.py
conda run -n booktrade python -m unittest discover -s tests/release -v

# 2. 离线迁移链与前端全套校验
conda run -n booktrade python -m dotenv -f .env.test run -- python -m alembic upgrade head --sql > $null
npm.cmd --prefix frontend run typecheck
npm.cmd --prefix frontend run lint
npm.cmd --prefix frontend test

# 3. 下一阶段（需用户明确授权 BT3-M1 后方可执行）入口：BT3-M1-T1
# 建立 libs/bt_common 与 services/ 骨架、deploy/bt3/ 隔离 Compose + Nginx 1.28 动态解析网关与内部 HTTPX 客户端
```
