# BookTrade BT3 微服务交易、投影与消息契约 V2.0

> 本契约基于代码库基线 `47f063fbd25d38f632bd9702ff94d8e5803613dd` 审计制定，与 [`BOOKTRADE_MICROSERVICES_MASTER_PLAN_V2.md`](BOOKTRADE_MICROSERVICES_MASTER_PLAN_V2.md) 共同构成实施与验收的唯一权威技术规范，完整继承原 `FLASH_SALE_CONTRACT.md` 全部库存与资格不变量。

## 1. 服务数据所有权、路由归属与读投影契约

### 1.1 权威写入边界
- **Auth (`auth_db`)**：唯一写入 `users`（新增单调递增 `security_version` 与 `profile_version`）、本地 `outbox_events`、`inbox_messages`。
- **Catalog (`catalog_db`)**：唯一写入 `books`（新增 `catalog_version` 与生命周期状态 `ACTIVE | DELETING`）、`reviews`、`tags`、`book_tags`、`book_favorites`、本地 `outbox_events`、`inbox_messages`。
- **Inventory (`inventory_db`，M2 过渡期为 `trade_db`)**：唯一写入 `listings`、`inventory_reservations`、`flash_activities`、`flash_requests`、`book_catalog_projection`、`seller_projection`、本地 `outbox_events`、`inbox_messages`。
- **Order (`order_db`，M3 独立)**：唯一写入 `orders`、`order_items`、`order_payments`、`saga_operations`、本地 `outbox_events`、`inbox_messages`。
- **隔离铁律**：各服务使用独立 PostgreSQL 数据库、独立非超级用户账号、独立 Alembic 迁移链与独立 ORM `MetaData`。严禁跨库外键、跨库 SQL JOIN、直接读取其他服务的数据库表或私有 Redis 键。历史订单明细快照（`book_uid`, `seller_uid`, `book_title`, `unit_price_cents`, `quantity`, `total_cents`）一旦确认不可随书目或商品改价而改变，金额一律使用整数分（`int` / `bigint`）。

### 1.2 外部路由修正与跨服务聚合契约
- `/api/v1/auth/*` → **Auth**。其中 `GET /api/v1/auth/me` 返回 `UserBooksModel` 时，身份字段取自 `auth_db`，用户的 `books` 与 `reviews` 摘要通过内部 HTTPX 只读接口从 **Catalog** 获取（带严格超时，Catalog 不可达时按契约返回受控 `503` 或明确契约响应，不查跨库 ORM）。
- `/api/v1/books/*`, `/api/v1/reviews/*`, `/api/v1/tags/*`, `/api/v1/favorites/*`, **`/api/v1/analytics/uv`** → **Catalog**。Catalog 热榜（`src/books/ranking.py`）与日 UV HLL/访客签名 Cookie（`src/analytics/uv.py`）改用独立配置 `CATALOG_TELEMETRY_SECRET`，严禁向 Catalog 分发 Auth 的 JWT 签名私钥。
- `/api/v1/listings/*` 与除订单模拟支付外的 `/api/v1/flash-sales/*` → **Inventory**（M2 为 Trade）。
- `/api/v1/orders/*` 与 **`POST /api/v1/flash-sales/orders/{order_uid}/simulate-payment`** → **Order**（M2 为 Trade）。Nginx 网关通过精确前缀 `location ^~ /api/v1/flash-sales/orders/` 优先路由至 Order；Order 保留隔离门禁检查、`buyer_uid == actor.uid` 及 `flash_activity_uid IS NOT NULL` 校验。

### 1.3 Trade / Inventory 书目与卖家读投影
为保持 `GET /api/v1/listings`（支持关键词 `q` 匹配书名/作者/ISBN，叠加库存/价格筛选、排序和分页）、`GET /api/v1/flash-sales` 单语句读取性能以及预留库存时本地生成 `book_title` 快照，`trade_db` / `inventory_db` 维护两张只读投影表：
- `book_catalog_projection`：`book_uid (PK)`, `title`, `author`, `isbn`, `publisher`, `published_date`, `published_date_precision`, `page_count`, `language`, `description`, `cover_url`, `owner_uid`, `source_version (BIGINT NOT NULL)`, `deletion_barrier (BOOLEAN NOT NULL DEFAULT false)`, `deleted_at (TIMESTAMPTZ NULL)`, `updated_at`。
- `seller_projection`：`user_uid (PK)`, `username`, `is_verified`, `source_version (BIGINT NOT NULL)`, `updated_at`。
- **同步与版本防护**：Catalog 与 Auth 在业务同事务写 Outbox 事件（携带聚合根单调递增 `source_version`）；Inventory 经 RabbitMQ Inbox 消费，执行条件更新 `WHERE excluded.source_version > current.source_version AND NOT current.deletion_barrier`，天然免疫消息重复与乱序回退。
- **上架兜底与重建对账**：若用户刚创建新书立即上架而异步投影事件尚未送达，Inventory 在本地未命中投影且无 `deletion_barrier` 时，允许通过内部只读 RPC 向 Catalog 拉取一次权威书目快照并幂等写入投影（同样受 `source_version` 保护）。提供管理端/CLI 投影对账与按游标重放重建工具。

## 2. 书目删除与商品上架的并发一致性契约

拆库移除 `fk_listings_book (ON DELETE RESTRICT)` 后，必须防止并发 `DELETE /api/v1/books/{book_uid}` 与 `POST /api/v1/listings` 产生无书目的孤儿商品：

1. **阶段一（Catalog 持久化删除意图）**：`Catalog.delete_book` 在本地事务中对 `books` 行加 `FOR UPDATE` 锁，校验调用者权限后将状态置为 `DELETING`（幂等允许已在 `DELETING` 的重试）并递增 `catalog_version` 提交事务，立即释放 `catalog_db` 行锁（严禁持锁发起远程调用）。处于 `DELETING` 的书目拒绝普通元数据修改。
2. **阶段二（Inventory 投影行锁与删除屏障）**：Catalog 调用 Inventory 内部幂等接口 `POST /internal/v1/catalog-barriers/books/{book_uid}/delete-check`（携带 `catalog_version`）：
   - Inventory 在 `inventory_db` 事务中 `INSERT ... ON CONFLICT DO NOTHING` 确保 `book_catalog_projection` 锚点行存在并对其执行 `SELECT ... FOR UPDATE`；
   - 查询 `EXISTS(SELECT 1 FROM listings WHERE book_uid = :uid)`（无论 `ACTIVE` 或 `INACTIVE`，与原外键 `RESTRICT` 语义严格一致）：
     - **若存在任何关联 Listing**：不设屏障，返回 `409 BookHasListings`；Catalog 随后将 `books` 状态从 `DELETING` 恢复为 `ACTIVE`，向调用方返回 `409 BookHasListings`。
     - **若不存在任何关联 Listing**：在同事务内设置 `book_catalog_projection.deletion_barrier = true, deleted_at = clock_timestamp(), source_version = GREATEST(source_version, :catalog_version)` 并提交，返回 `200 BarrierEstablished`。
   - 与此同时，`Inventory.create_listing` 在插入 `listings` 前必须在同一 `inventory_db` 事务内对 `book_catalog_projection` 执行 `SELECT ... FOR KEY SHARE`（或 `FOR UPDATE`）并校验 `deletion_barrier = false AND deleted_at IS NULL`；任何并发上架与删书在同一投影行锁上严格串行化！
3. **阶段三（Catalog 物理删除与崩溃恢复）**：收到 `BarrierEstablished` 后，Catalog 在本地事务中物理删除 `books` 行、写入 `BookDeleted` Outbox 事件并失效详情缓存。若阶段一提交后进程崩溃，后台恢复任务扫描超时滞留的 `DELETING` 记录，重放阶段二：若屏障已建立或无商品则完成阶段三删除；若有商品则回退为 `ACTIVE`。迟到的旧 `BookCreated/Updated` 事件因 `deletion_barrier = true` 被投影表拒绝复活。

## 3. 双通道 Outbox 与幂等 Inbox 消息契约

### 3.1 消息信封
统一 JSON 信封：`message_id (UUID)`, `kind ('EVENT' | 'COMMAND' | 'REPLY')`, `type (str)`, `schema_version (int)`, `producer (str)`, `aggregate_id (UUID)`, `aggregate_version (int | null)`, `correlation_id (UUID)`, `causation_id (UUID | null)`, `traceparent (str | null)`, `occurred_at (ISO8601 UTC)`, `payload (object)`。绝不包含明文密码、令牌或邮件正文。

### 3.2 双通道状态机分离（消除 120s 误重投）
`outbox_events` 增加 `channel ('RABBITMQ' | 'LOCAL_CELERY')` 与路由键元数据：
- **`RABBITMQ` 通道**：状态流转为 `PENDING -> PUBLISHED | FAILED`。Dispatcher 短事务 `SKIP LOCKED` 认领租约后释放 DB 连接，通过开启 **Publisher Confirms** 与 **`mandatory=True`（监听 `basic.return` 不可路由回退）** 的持久化信道发布至持久化 Exchange/Queue；收到 Broker Confirm 且未触发 `basic.return` 后，将 Outbox 标为终态 `PUBLISHED`（记录 `published_at`）。**严禁等待远端服务回调修改发送方 Outbox 表**；跨服务业务是否成功由 `saga_operations` / `orders` / `flash_requests` 经回复事件或对账追踪。
- **`LOCAL_CELERY` 通道**：保留现有 `PENDING -> DELIVERED (+120s 租约) -> COMPLETED | FAILED` 状态机与 `consume_external` 围栏语义，继续承载本服务内的验证邮件发送、详情缓存失效补救及开放抢购取消后的 Redis Lua 库存回补。

### 3.3 消费端幂等 Inbox、退避与死信
- 各服务本地维护 `inbox_messages(consumer, message_id PK, message_type, payload_hash, received_at, processed_at)`。
- 消费者在**同一本地 PG 事务**中插入 `inbox_messages` 并执行业务状态变更（及必要的回复 Outbox），**事务提交成功后才发送 RabbitMQ `basic.ack`**。
- 相同 `(consumer, message_id)` 且 `payload_hash` 一致的重复投递直接幂等跳过并 `ACK`（若原处理已产出结果 Outbox，由 Outbox 自身保证投递，不重复执行业务扣减/加库）；同 ID 异载荷记录严重告警并转入死信或人工核查。
- 临时依赖异常执行有限次数指数退避重投；超过最大尝试次数或不可恢复格式错误路由至专用持久化 DLQ（`*.dlq`），支持经审计授权按原 `message_id` 重放。

## 4. 普通订单契约（同步幂等预留 RPC + Saga 异常恢复）

### 4.1 持久化优先与正常/异常双路径
1. **步骤 1（Order 持久化受理与抢占幂等键）**：
   客户端调用 `POST /api/v1/orders/`（携带 `Idempotency-Key` 与 `{listing_uid, quantity}`）。Order 在 `order_db` 本地短事务中：
   - 以 `(buyer_uid, idempotency_key)` 唯一约束原子抢占订单行：若键已存在，校验 `request_hash`（不一致返 `409 IdempotencyConflict`；一致则按当前订单状态返回：已 `PENDING_PAYMENT/PAID/CANCELLED` 返 `200 OK`，仍处 `PROCESSING` 返 `202 Accepted`，已 `FAILED` 返对应冲突码或终态视图）；
   - 新请求插入 `Order(uid=order_uid, status='PROCESSING', expires_at=NULL)` 与 `SagaOperation(saga_id, order_uid, reservation_id=uuid5(order_uid, 'reserve'), step='RESERVING', status='IN_FLIGHT')` 并**立即提交事务**，绝不持 DB 锁发起远程调用。
2. **步骤 2（Inventory 同步幂等预留 RPC）**：
   Order 调用 Inventory `POST /internal/v1/reservations`（载荷含稳定 `reservation_id`, `order_uid`, `buyer_uid`, `listing_uid`, `quantity`）。Inventory 在 `inventory_db` 单事务中：
   - 先查 `inventory_reservations(reservation_id)`：若存在取消墓碑（`RELEASED` 先到），直接返回已释放拒绝；若已 `RESERVED`，幂等返回原快照；
   - 否则校验商品存在、`ACTIVE`、`seller_uid != buyer_uid`、`stock >= quantity` 且投影未删除，原子更新 `stock = stock - qty, reserved_stock = reserved_stock + qty`，关联 `book_catalog_projection` 读取 `book_title`，写入 `inventory_reservations(status='RESERVED', price_cents, book_title, ...)` 并返回快照（业务不满足则返回明确错误码：`LISTING_NOT_FOUND` / `SELF_PURCHASE` / `LISTING_INACTIVE` / `INSUFFICIENT_STOCK`）。
3. **步骤 3a（正常快速路径，保持 100% 同步体验）**：
   - 收到预留成功快照：Order 在本地事务将订单条件推进为 `PENDING_PAYMENT`，写入 `OrderItem` 不可变快照、设置 `expires_at = clock_timestamp() + 15min`、更新 Saga 为 `RESERVED_WAITING_SETTLEMENT`，向客户端返回 **`201 Created` `OrderModel`**。
   - 收到明确业务拒绝：Order 在本地事务将订单与 Saga 标记为 `FAILED(failure_code)`（释放或不保留库存占用），并向客户端直接抛出原兼容 HTTP 错误（`404 ListingNotFound` 或 `409 SelfPurchase / ListingInactive / InsufficientStock`）；若同一幂等键再次重放确定失败请求，按统一规则返回一致的冲突响应。
4. **步骤 3b（RPC 超时 / 5xx / 连接中断未知路径）**：
   - Order **严禁盲目判定失败或擅自释放未核实的预留**，保持 `status = 'PROCESSING'`，向客户端返回 **`202 Accepted`**（`OrderModel` 允许 `status='PROCESSING'` 时 `item=null, expires_at=null`）。
   - 客户端与 Vue 前端保留原 `Idempotency-Key` 跳转或退避轮询 `GET /api/v1/orders/{order_uid}`。
   - Order 后台 Saga 恢复器按指数退避查询 `GET /internal/v1/reservations/{reservation_id}`（或重放幂等预留/释放）：若核实 Inventory 已 `RESERVED` 且订单未被用户取消，则补齐 `OrderItem` 与 `expires_at` 推进至 `PENDING_PAYMENT`；若核实未预留或超时放弃，则先向 Inventory 写入 `ReleaseReservation` 取消墓碑确认 `RELEASED/NONE` 后置订单为 `CANCELLED/FAILED`。

### 4.2 支付 Pivot 事务、取消与超时唯一裁决
- **唯一裁决权**：`Inventory` 一旦确认 `RESERVED`，**绝不自行按时间过期释放库存**；预留走向核销（`COMMITTED`）还是释放（`RELEASED`）完全由 `Order` 在本地通过 `SELECT ... FOR UPDATE` / 条件更新互斥裁决。
- **模拟支付（Pivot Transaction，无 `PAYMENT_PROCESSING`）**：
  `POST /api/v1/orders/payments/simulated`（及抢购模拟支付口）校验 HMAC 签名后，在 `order_db` 单一事务内：
  1. 锁定订单，若已 `PAID` 则校验 `OrderPayment(txn_id, amount_cents)` 幂等返回 `200 PaymentReceipt`（异参返 `409 PaymentTxnConflict`）；
  2. 校验 `status == 'PENDING_PAYMENT'` 且 `clock_timestamp() < expires_at` 及金额一致；
  3. 原子插入 `OrderPayment`、将 `Order.status` 更新为 **`PAID`**、更新 Saga 状态并写入 `CommitReservation(reservation_id, order_uid, txn_id)`（`RABBITMQ` Outbox）；
  4. 事务提交后**立即同步返回 `200 OK PaymentReceipt`**。
  Inventory 消费 `CommitReservation` 执行幂等可重试核销：`RESERVED -> COMMITTED`，扣减 `listings.reserved_stock`（活动单则 `flash_activities.reserved -> sold` 并扣减 `listings.flash_stock`），并在完成后发送 `ReservationCommitted` 回执供 Order 关闭 Saga 记录。由于预留早已锁定且决策互斥，该步骤不存在合法业务拒绝，网络/进程故障靠 Outbox 与对账无限重试直至收敛。
- **取消与到期回收**：
  用户调用 `POST /api/v1/orders/{order_uid}/cancel` 或 Order 定时过期扫描器命中 `status = 'PENDING_PAYMENT' AND expires_at <= clock_timestamp()` 时，在 `order_db` 同事务内与支付互斥地将状态置为 **`CANCELLED`**，并写入 `ReleaseReservation(reservation_id, order_uid, reason)`（`RABBITMQ` Outbox）。若用户对仍处 `PROCESSING` 的未知订单发起取消，Order 记录取消意图并向 Inventory 发送 `ReleaseReservation` 建立防迟到预留墓碑，待确认无有效占用后收敛为 `CANCELLED`。Inventory 收到 `ReleaseReservation` 幂等执行 `RESERVED -> RELEASED` 并归还对应库存（仅一次）。

## 5. 分布式鉴权契约（非对称 JWT + 安全态分级校验）

1. **密钥与签发**：Auth 使用 `Ed25519`（首选）或 `RS256` 私钥签发 Access Token 与 Refresh Token，JWT Header 含 `kid`；Catalog、Inventory、Order 仅挂载只读公钥（或启动/轮换时缓存 JWKS），绝不持有私钥。
2. **Claims 与安全版本**：Access Token 载荷含 `sub (uid)`, `sid`, `jti`, `token_use='access'`, `role`, `is_verified`, `cred_ver (security_version)`, `iat`, `exp`（短 TTL，默认 10–15 分钟）。
3. **验证分级**：
   - **标准与高并发请求（含 `POST /flash-sales/{uid}/purchase`）**：服务在本地用公钥验签并校验 `exp`/`role`/`is_verified`，随后在 `redis-critical` 一次流水线/MGET 检查 `auth:session:{sid}`、`auth:jti:{jti}` 与 `auth:user_ver:{sub}`（当用户改密、重置密码、被撤销角色或禁用时，Auth 在写入 `auth_db` 后同步/通过高优本地任务写入 `auth:user_ver:{sub} = new_version`）。**全程零 Auth HTTP RPC、零 `auth_db` 查询**。
   - **高敏管理写操作（如激活/恢复/关闭抢购活动、管理员标签/全局操作、内部重放）**：除本地验签与 Redis 检查外，可按契约调用 `Auth` 内部校验接口复核实时角色与账户状态。
   - **Fail-Closed 铁律**：若 `redis-critical` 不可达或超时，所有需要认证的接口一律拒绝并返回 `503 AuthenticationUnavailable`，严禁退化为仅验签放行已注销/改密令牌。
4. **服务间内部认证**：Nginx 网关对所有外部请求强制剥离/重写 `X-Internal-*` 请求头；内部 `/internal/v1/*` 接口仅监听容器内部网络并校验独立服务间凭证（HMAC/Bearer Service Token），服务身份与终端用户身份严格分离。

## 6. 跨服务限时抢购契约

1. **状态码精确定义**：
   - `QUEUED`（`HTTP 202`）：Lua 准入成功并写入 Stream，等待 Inventory Stream Consumer 处理。
   - `PREPARING`（`HTTP 503`）：Redis 账本在 Lua `XADD` 完成前残留的瞬态未决记录，由 `repair.lua` 恢复入队，客户端收到 `503` 按原键退避重试。
   - `PROCESSING`（`HTTP 202`）：Inventory Stream Consumer 已在 `inventory_db` 持久化 `FlashRequest(PROCESSING)` 与活动库存预留，正通过 RabbitMQ 等待 Order 创建抢购订单并回传确认。同幂等键重放与 `GET /flash-sales/requests/{request_id}` 查询均明确返回处理中（`purchase` 重放返回 `202`，`requests` 查询返回 `200` + `status='PROCESSING'`），严禁误返 `503`。
   - `SUCCEEDED`（`purchase` 重放 `200`，含 `order_uid`）/ `FAILED`（`purchase` 重放 `409`，含 `failure_code`）/ `UNKNOWN`（`purchase` `503`，仅当 Redis 丢失且 PG 无持久记录时出现，前端不换键盲买）。
2. **异步落单与失败补偿闭环**：
   - Stream Consumer 在 `inventory_db` 同事务写入 `FlashRequest(PROCESSING)`、扣减 `flash_activities.available -> reserved`、登记 `inventory_reservations(RESERVED)` 并写入 `FlashStockReserved`（`RABBITMQ` Outbox），提交后 `XACK` Stream 消息（此时 Redis 账本保持处理中，不标 `SUCCEEDED`）。
   - Order 消费 `FlashStockReserved`（Inbox 同事务）：校验 `(flash_activity_uid, buyer_uid)` 唯一约束，创建 `Order(PENDING_PAYMENT, expires_at=now+15m)` 与 `OrderItem` 快照，写入 `FlashOrderCreated(request_uid, reservation_id, order_uid)` Outbox；若违反唯一约束或不可落单，持久化拒绝屏障并写 `FlashOrderRejected(request_uid, reservation_id, reason)` Outbox。
   - Inventory 消费 `FlashOrderCreated`：同事务关联 `FlashRequest.order_uid`、置 `status='SUCCEEDED'`，再同步 Redis 账本终态。若消费 `FlashOrderRejected`：同事务置 `FlashRequest(FAILED)`、释放预留（活动 `ACTIVE` 返 `available` 并经本地 Outbox 执行幂等 Lua 归还 Redis 配额与买家资格；`CLOSING/CLOSED` 归还普通库存 `listings.stock` 并记 `returned`）。
3. **活动关闭、恢复与守恒**：
   - 严格保持 `quota = available + reserved + sold + returned` 与 `listings` 库存守恒：`初始库存 + 累计补货 - 累计减量 = listings.stock + listings.reserved_stock + listings.flash_stock + 历史已成交普通单数量 + 历史已成交抢购单数量`（其中 `listings.flash_stock == Σ 未结清活动的 (available + reserved)`）。
   - `close` 先将活动置 `CLOSING` 并围栏（`fence`）当前代次阻止新准入；必须等待所有已进入 PG 的 `FlashRequest(PROCESSING)` 收到 Order 确定结果（或经跨服务对账明确终止）后，才结算剩余 `available -> returned` 回拨 `listings.stock` 并置 `CLOSED`。关闭后仍处于 `PENDING_PAYMENT` 的抢购单若取消或超时，经 `ReleaseReservation` 直接回拨 `listings.stock` 并累加 `returned`，绝不与关闭结算重复加库。
   - 单库测试对照口 `/purchase/pg` 在 M4 拆库后不再跨库直写 PG，仅作为明确标注的隔离同步预留对照入口（或按门禁安全停用），绝不充当生产回退路径。

## 7. WSL2 资源与 PostgreSQL 连接池预算契约

基于本机 WSL2 实测（`6.6 GiB` 总内存、`16` 逻辑核、宿主常驻 8 个无关容器），冻结微服务栈硬性配额：

| 组件 / 容器 | 默认实例数 | 内存上限 (`mem_limit`) | PG 连接池 (`pool_size + max_overflow`) | 说明 |
|---|---:|---:|---:|---|
| `postgres` (`postgres:16-alpine`, `max_connections=150`) | 1 | `320m` | — | 承载 `auth_db`, `catalog_db`, `inventory_db`, `order_db` 4 库及独立非超级用户角色 |
| `redis-critical` (`noeviction`, AOF) | 1 | `192m` | — | 认证撤销/安全版本/限流、抢购账本与 Stream、Celery Broker（按前缀与 ACL 隔离） |
| `redis-cache` (`allkeys-lru`) | 1 | `96m` | — | Catalog 详情缓存、热门 ZSet、日 UV HLL |
| `rabbitmq` (`rabbitmq:3.13-alpine`) | 1 | `256m` | — | 跨服务持久化事件/命令总线（调优 `vm_memory_high_watermark=0.6`） |
| `gateway` (`nginx:1.28-alpine`) | 1 | `64m` | — | 宿主机仅暴露 `127.0.0.1:18180`（避让 `8000/8001/5181/18080/18105`） |
| `auth-api` / `catalog-api` / `inventory-api` / `order-api` | 4 (各 1，压测可扩至 2) | `160m × 4` (`640m`) | 各 `4 + 4 = 8`（4 服务共 `32`，双副本扩容上限 `48`） | `uvicorn` 单 worker 异步进程，配置 `DB_POOL_TIMEOUT_SECONDS=2` |
| `auth-worker`（保留 Celery + 消费探针守护 + Auth Outbox Relay） | 1 | `224m` | `2`（Celery `NullPool` 并发 2 + Relay 短连接 1 = 峰值 `3`） | 保持既有邮件与 Celery 可靠消费语义，不重写已验证机制 |
| `catalog-worker` / `inventory-worker` / `order-worker` | 3 (各 1) | `144m × 3` (`432m`) | 各 `2 + 1 = 3`（3 服务共 `9`） | 单 `asyncio` 守护进程合并运行本服务的 RabbitMQ Outbox Relay + Inbox Consumer + 本地定时恢复/过期扫描（Inventory 含按需 Stream Consumer 或独立 `--profile flash` `128m` / `2` 连接） |
| **默认常驻总计** | **13 容器** | **`2,224 MiB` (~2.17 GiB)** | **常态峰值 `44` 连接（扩容与迁移峰值 `≤ 64` / `150`）** | 为 WSL2 预留 `> 4.0 GiB` 余量，完全不影响宿主其他项目 |
| 可选 `--profile observability` (`otel-collector`, `jaeger`, `prometheus`, `grafana`) | 按需 4 | `≤ 896m` | `0` | 仅在 M5 验收与按需排障时启动，验收后 `stop` 释放内存 |
