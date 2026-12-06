# BookTrade 四服务架构与核心业务技术流程详解

本文档基于仓库 `microservices` 分支最终定版源码编写，系统说明 BookTrade 微服务系统的启动依赖、网关流量分发、四库隔离边界、八条核心业务链路的真实执行路径，以及各基础设施组件在项目中的具体职责边界。

---

## 第一部分：整体架构与运行流程

### 1.1 系统拓扑与组件启动依赖顺序

BookTrade 微服务栈由 [`deploy/bt3/compose.bt3.yml`](../../deploy/bt3/compose.bt3.yml)（开发/验证栈 `booktrade-bt3`）与 [`deploy/bt3/compose.bt3-demo.yml`](../../deploy/bt3/compose.bt3-demo.yml)（带静态前端托管的独立演示栈 `booktrade-bt3-demo`）编排，共包含 **13 个默认常驻容器**、**4 个一次性迁移容器** 以及 **4 个按需启用的可观测性容器**（`--profile observability`）。

```mermaid
flowchart LR
  subgraph S1["阶段 1：状态与消息基础设施"]
    PG[("postgres:16-alpine<br/>init-databases.sh 四库隔离")]
    RCrit[("redis-critical<br/>noeviction + AOF")]
    RCache[("redis-cache<br/>allkeys-lru")]
    MQ[["rabbitmq:3.13<br/>vhost: /bt3"]]
  end

  subgraph S2["阶段 2：独立 Alembic 迁移（一次性）"]
    MAuth["auth-migrate<br/>bt3_auth_0001"]
    MCat["catalog-migrate<br/>bt3_catalog_0001"]
    MInv["inventory-migrate<br/>bt3_inventory_0001"]
    MOrd["order-migrate<br/>bt3_order_0001"]
  end

  subgraph S3["阶段 3：业务 API 与后台 Worker"]
    AuthAPI["auth-api"]
    CatAPI["catalog-api"]
    InvAPI["inventory-api"]
    OrdAPI["order-api"]
    AuthW["auth-worker"]
    CatW["catalog-worker"]
    InvW["inventory-worker"]
    OrdW["order-worker"]
  end

  subgraph S4["阶段 4：统一流量入口"]
    GW["gateway (nginx:1.28-alpine)<br/>127.0.0.1:18180 / :5182"]
  end

  PG --> MAuth & MCat & MInv & MOrd
  MAuth & RCrit --> AuthAPI & AuthW
  MQ --> AuthW & CatW & InvW & OrdW
  MCat & RCrit --> CatAPI & CatW
  MInv & RCrit & MQ --> InvAPI & InvW
  MOrd & RCrit & MQ --> OrdAPI & OrdW
  AuthAPI & CatAPI & InvAPI & OrdAPI --> GW
```

启动关键约束：
1. **PostgreSQL 多库物理隔离初始化**：[`deploy/bt3/postgres/init-databases.sh`](../../deploy/bt3/postgres/init-databases.sh) 在首次建卷时创建 `bt3_auth`/`auth_db`、`bt3_catalog`/`catalog_db`、`bt3_inventory`/`inventory_db`、`bt3_order`/`order_db` 四组非超管角色（`NOSUPERUSER NOCREATEDB NOCREATEROLE`），并执行 `REVOKE ALL ON DATABASE ... FROM PUBLIC` 与 `REVOKE ALL ON SCHEMA public FROM PUBLIC`，从数据库权限层彻底阻断跨库 SQL 访问。
2. **迁移先于服务启动**：四个 `*-migrate` 容器分别读取各自服务目录下的 `alembic.ini`，将迁移版本写入独立版本表（如 `alembic_version_inventory`、`alembic_version_order`），仅在退出码为 `0` 后才放行对应 `*-api` 与 `*-worker`。
3. **非阻塞缓存依赖**：`catalog-api` 将 `redis-critical` 列为强依赖（用于鉴权状态核验），而将 `redis-cache` 设计为弱依赖——即便 `redis-cache` 宕机，`catalog-api` 的 `/health/ready` 依然返回 `200`，自动降级为有界 PostgreSQL 直读。

---

### 1.2 前端请求经由 Nginx 网关的分发机制

外部浏览器仅能访问 Nginx 网关容器（开发栈 [`deploy/bt3/nginx/nginx.conf`](../../deploy/bt3/nginx/nginx.conf)，演示栈 [`deploy/bt3/nginx/demo.conf`](../../deploy/bt3/nginx/demo.conf)），所有后端容器均位于内部桥接网络 `bt3_internal`。

网关承担五项关键职责：
1. **外部安全隔离与防伪造剥离**：
   - 显式拦截 `location = /metrics` 与 `location ^~ /internal/` 直接返回 `404`，防止外部抓取内部监控指标或调用服务间私有接口。
   - 在 [`deploy/bt3/nginx/proxy_common.conf`](../../deploy/bt3/nginx/proxy_common.conf) 中将外部请求携带的 `X-Internal-Service`、`X-Internal-Token`、`X-Internal-Timestamp`、`X-Internal-Signature` 全部强制置空，杜绝客户端伪造内部服务身份。
2. **动态 DNS 服务发现**：各 `upstream` 配置 `resolver 127.0.0.11 valid=2s ipv6=off` 与 `server <svc>-api:8000 resolve`，当任一微服务容器重建或水平扩容变更容器 IP 时，网关在 `2s` 内自动更新上游地址，无需重载 Nginx。
3. **路径精确分流**：

| 外部请求路径匹配规则 | 目标上游服务 | 说明 |
| --- | --- | --- |
| `^~ /api/v1/flash-sales/orders/` | `order-api` | **高优先级覆盖**：抢购订单的模拟支付归属订单域裁决 |
| `= /api/v1/orders`、`^~ /api/v1/orders/` | `order-api` | 普通订单创建、查询、取消、模拟支付 |
| `= /api/v1/listings`、`^~ /api/v1/listings/` | `inventory-api` | 二手商品市场检索、卖家上下架、调价与库存管理 |
| `= /api/v1/flash-sales`、`^~ /api/v1/flash-sales/` | `inventory-api` | 抢购活动列表、预热激活、Lua 准入、结果轮询、关闭与对账 |
| `^~ /api/v1/auth/` | `auth-api` | 注册、邮箱验证、登录、刷新、注销、密码重置、个人主页聚合 |
| `/api/v1/books\|reviews\|tags\|favorites\|analytics/*` | `catalog-api` | 书目 CRUD、详情缓存、热榜、收藏、书评、标签与日 UV 统计 |
| `/health/live`、`/health/ready` | `gateway` 本地返回 | `scope="gateway_only"`，不因单个下游故障将整站摘流 |
| `/health/services/{auth,catalog,inventory,order}/ready` | 对应 `*-api` | 单服务粒度就绪探针 |

4. **入口限流与请求体保护**：配置 `limit_req_zone ... rate=80r/s`（`burst=40 nodelay`，超限返回 `429`）与 `client_max_body_size 128k`（超限返回 `413`）。
5. **演示栈 SPA 邮件链接兼容**：在 `demo.conf` 中，`GET /api/v1/auth/verify/{token}` 校验通过后由网关将 JSON API 响应转换为前端路由跳转，或对非 `/api/`、`/health/` 路径执行 `try_files $uri $uri/ /index.html` 托管编译后的 Vue 3 静态资源。

---

### 1.3 四个微服务的职责、数据库归属与通信总览

| 服务 | 独占数据库与核心表 | 同步通信（HTTPX + HMAC） | 异步通信（RabbitMQ / Redis Stream / Celery） |
| --- | --- | --- | --- |
| **Auth** (`services/auth`) | `auth_db`：`users`、`outbox_events` | 调用 `catalog-api` 拉取用户发布图书与书评聚合（`/auth/me`）；向 `inventory-api` 暴露卖家状态快照 | `LOCAL_CELERY` 投递验证/重置邮件；`RABBITMQ` 发布 `user.upserted.v1` |
| **Catalog** (`services/catalog`) | `catalog_db`：`books`、`reviews`、`tags`、`book_tags`、`book_favorites`、`outbox_events` | 删除书目时调用 `inventory-api` 删除屏障检查 RPC；向 `auth-api`/`inventory-api` 暴露只读内部查询 | `LOCAL_CELERY` 通道由 `catalog-worker` 兜底清理详情缓存；`RABBITMQ` 发布 `book.upserted.v1`、`book.deleted.v1` |
| **Inventory** (`services/inventory`) | `inventory_db`：`listings`、`inventory_reservations`、`flash_activities`、`flash_requests`、`book_catalog_projection`、`seller_projection`、`outbox_events`、`inbox_messages` | 接收 `order-api` 同步库存预留/查询 RPC；接收 `catalog-api` 删除屏障 RPC；投影缺失时拉取 `catalog`/`auth` 快照；对账时查询 `order-api` 活动订单计数 | **Redis Stream**：抢购请求削峰消费；**RabbitMQ Inbox**：消费投影事件、库存核销/释放命令、抢购落单回执；**RabbitMQ Outbox**：发布核销/释放回执与 `flash.stock_reserved.v1`；**本地 Outbox**：开放期取消回补 Redis 配额 |
| **Order** (`services/order`) | `order_db`：`orders`、`order_items`、`order_payments`、`saga_operations`、`outbox_events`、`inbox_messages` | 普通建单与 Saga 恢复时调用 `inventory-api` 预留与查询接口；对账 CLI 拉取 `inventory-api` 预留账本 | **RabbitMQ Outbox**：发布 `inventory.commit_reservation.v1`、`inventory.release_reservation.v1`、`flash.order_created.v1`、`flash.order_rejected.v1`；**RabbitMQ Inbox**：消费 `bt3.order.replies` 与 `bt3.order.flash_orders` |

---

## 第二部分：八大核心业务流程源码级追踪

### 2.1 用户注册、验证、登录、Token 刷新、注销与分布式鉴权

- **源码入口**：
  - 路由层：[`services/auth/routes.py`](../../services/auth/routes.py)
  - 领域服务：[`services/auth/service.py`](../../services/auth/service.py)（`AuthService`）
  - 令牌签发与状态位：[`services/auth/security.py`](../../services/auth/security.py)、[`services/auth/security_sync.py`](../../services/auth/security_sync.py)
  - 下游共享本地验签器：[`libs/bt_common/auth_verify.py`](../../libs/bt_common/auth_verify.py)
- **涉及表与 Redis 键**：
  - `auth_db`：`users`（含 `security_version`、`profile_version`、`is_verified`、`is_active`）、`outbox_events`
  - `redis-critical`：`{prefix}auth:session:{sid}`、`{prefix}auth:jti:{jti}`、`{prefix}auth:refresh_current:{sid}`、`{prefix}auth:user_ver:{uid}`、`{prefix}auth:user_disabled:{uid}`、`{prefix}auth:limit:v1:*`

```mermaid
sequenceDiagram
  autonumber
  actor User as 浏览器用户
  participant Auth as auth-api
  participant AuthDB as auth_db
  participant AuthW as auth-worker
  participant RCrit as redis-critical
  participant MQ as RabbitMQ
  participant Inv as 下游服务 (Catalog/Inventory/Order)

  User->>Auth: POST /api/v1/auth/signup
  Auth->>AuthDB: 同事务 INSERT users(security_version=1, profile_version=1)<br/>+ Outbox(LOCAL_CELERY: auth.email.verify)<br/>+ Outbox(RABBITMQ: user.upserted.v1)
  Auth-->>User: 201 Created
  AuthW->>AuthDB: SKIP LOCKED 领取双通道 Outbox
  AuthW->>MQ: 发布 user.upserted.v1 (同步卖家读投影)

  User->>Auth: GET /api/v1/auth/verify/{token}
  Auth->>AuthDB: mark_verified() -> is_verified=true, profile_version+=1<br/>+ Outbox(RABBITMQ: user.upserted.v1)

  User->>Auth: POST /api/v1/auth/login
  Auth->>RCrit: 滑动窗口限流校验 + 写入 refresh_current:{sid}
  Auth-->>User: Ed25519 Access JWT (900s) + Refresh JWT (Cookie/Body)

  User->>Inv: 携带 Bearer Access JWT 请求业务接口 (如抢购/下单)
  Inv->>Inv: PublicKeyRing 本地 Ed25519 公钥验签 (校验 alg=EdDSA, kid, exp)
  Inv->>RCrit: 单次 MGET(session:{sid}, jti:{jti}, user_ver:{sub}, user_disabled:{sub})
  RCrit-->>Inv: 0.5s 预算内返回状态 (若 Redis 不可达则 503 Fail-Closed)
  Inv-->>User: 鉴权通过 (全程 0 次 auth-api RPC 调用)
```

**关键实现细节**：
1. **双通道 Outbox 隔离**：`create_user()`（`services/auth/service.py:54-83`）在同一本地事务中同时写入 `channel='LOCAL_CELERY'` 的邮件事件与 `channel='RABBITMQ'` 的 `user.upserted.v1` 事件。`auth-worker` 内置两个互不干扰的消费循环，分别驱动 Celery 邮件发送与 RabbitMQ 拓扑投递。
2. **即时权限/密码吊销而无需缩短 JWT 至秒级**：当用户重置密码（`reset_password:98-109`）或管理员封禁账号/变更角色（`update_security_state:111-146`）时，`users.security_version` 自增并通过同步调用 + `LOCAL_CELERY` 兜底事件写入 `redis-critical` 的 `auth:user_ver:{uid}` 或 `auth:user_disabled:{uid}`。下游服务在 `SecurityStateVerifier.verify_claims()`（`libs/bt_common/auth_verify.py:167-211`）中通过**一次四键 `MGET`** 比对 `claims.cred_ver < min_ver`，毫秒级使旧 Token 立即失效（返回 `401 token_revoked` 或 `403 account_disabled`）。
3. **Refresh Token 并发轮换防重放**：刷新接口在 `redis-critical` 上使用原子比对旋转 `refresh_current:{sid}`，旧 `jti` 立即失效，并发重放旧 Refresh Token 会触发重用拒绝。

---

### 2.2 图书搜索、详情多级缓存回填、收藏、书评与热门排行

- **源码入口**：
  - 路由与服务：[`services/catalog/routes.py`](../../services/catalog/routes.py)、[`services/catalog/service.py`](../../services/catalog/service.py)
  - 详情防击穿缓存：[`services/catalog/cache.py`](../../services/catalog/cache.py)（`BookDetailCache`）
  - 热榜与独立访客：[`services/catalog/ranking.py`](../../services/catalog/ranking.py)、[`services/catalog/uv.py`](../../services/catalog/uv.py)
- **涉及表与缓存键**：
  - `catalog_db`：`books`（含 `lifecycle_status`、`catalog_version`）、`reviews`、`tags`、`book_tags`、`book_favorites`、`outbox_events`
  - `redis-cache`：详情缓存键、空值负缓存哨兵、回填租约锁、ZSet 日榜/周榜键、HyperLogLog 日 UV 键

**核心机制**：
1. **详情读取防击穿与防雪崩（`BookDetailCache`）**：
   - 命中 `redis-cache` 正缓存时直接反序列化返回（`0` 次数据库查询）；命中负缓存哨兵时直接返回 `404 BookNotFound`，阻挡恶意随机 UUID 穿透。
   - 缓存未命中时通过 Lua 脚本竞争单键短期回填租约：获锁协程进入进程级并发信号量（`BOOK_DETAIL_ORIGIN_LIMIT=4`）回源查询 PostgreSQL，并在会话级执行 `SET LOCAL statement_timeout = 600ms`（`services/catalog/service.py:69-71`），回填时附加随机 TTL 抖动防止集体过期雪崩；未获锁协程短暂退避轮询缓存，超时则受控进入有界回源。
   - 若 `redis-cache` 整体宕机，客户端自动捕获连接异常降级为信号量保护下的 PG 直读，绝不向上抛出 `500`（对应压测实验 `E2c` `0%` 错误率）。
2. **写后双删 + Outbox 最终一致失效**：书目更新（`update_book:146-170`）或新增/修改/删除书评（`ReviewService:305-360`）时，在 `catalog_db` 本地事务内写入 `LOCAL_CELERY` 失效事件，提交后立即主动 `DEL` 缓存键，`catalog-worker` 异步二次删除兜底，消除并发读写脏留存。
3. **ZSet 热门榜与可选 HLL UV**：详情成功响应后以非阻塞方式向 `redis-cache` 的按日/按周分片 ZSet 累加阅读热度（`/api/v1/books/popular` 聚合窗口分数并回填书目摘要）；当 `BOOK_UV_ENABLED=true` 时，使用独立 `CATALOG_TELEMETRY_SECRET` 对访客标识做 HMAC 摘要后写入 HyperLogLog（`PFADD`/`PFCOUNT`），兼顾隐私脱敏与常数级内存占用。

---

### 2.3 商品上架、版本化读投影同步与三阶段书目删除屏障

- **源码入口**：
  - 商品上架与市场查询：[`services/inventory/listings_service.py`](../../services/inventory/listings_service.py)（`ListingService`）
  - 读投影维护与删除屏障锁协议：[`services/inventory/projections.py`](../../services/inventory/projections.py)
  - 书目三阶段删除与崩溃恢复：[`services/catalog/service.py`](../../services/catalog/service.py)（`delete_book`、`recover_stuck_deleting_books`）

#### （1）版本化读投影与单库市场检索
`inventory_db` 不跨库访问 `catalog_db` 或 `auth_db`，而是维护 `book_catalog_projection` 与 `seller_projection` 两张本地投影表：
- **异步主链路**：`inventory-worker` 监听 `bt3.inventory.projections` 队列（绑定 `book.upserted.v1`、`book.deleted.v1`、`user.upserted.v1`）。`upsert_book_projection()`（`services/inventory/projections.py:64-121`）使用 PostgreSQL `ON CONFLICT (book_uid) DO UPDATE ... WHERE excluded.source_version > book_catalog_projection.source_version AND deletion_barrier IS FALSE`，保证乱序旧事件绝不覆盖新数据，也绝不复活已删除书目。
- **按需拉取兜底（Pull-on-Miss）**：若卖家在刚创建新书后毫秒内立即上架，RabbitMQ 投影事件尚未到达，`create_listing()`（`listings_service.py:86-103`）会先执行 `session.rollback()` 释放事务，通过内部 HTTPX 拉取 `/internal/v1/catalog/books/{uid}` 与 `/internal/v1/auth/users/{uid}/status` 快照写入投影，**绝不在持有数据库连接/行锁期间发起网络 RPC**。
- **市场单次 SQL 查询**：`get_public_page()`（`listings_service.py:142-175`）直接在 `inventory_db` 内 `JOIN listings + book_catalog_projection + seller_projection` 完成关键词搜索、库存筛选、价格排序与分页。因此当 `catalog-api` 停机时，商品市场仍保持 `100%` 可用。

#### （2）防止“删书与上架并发产生孤儿商品”的三阶段行锁屏障

```mermaid
sequenceDiagram
  autonumber
  participant Seller as 卖家 A (上架)
  participant Owner as 书目创建者/管理员 (删书)
  participant CatAPI as catalog-api (catalog_db)
  participant InvAPI as inventory-api (inventory_db)
  participant CatW as catalog-worker

  Owner->>CatAPI: DELETE /api/v1/books/{book_uid}
  Note over CatAPI: 阶段 1：FOR UPDATE 锁书目行<br/>置 lifecycle_status='DELETING', catalog_version+=1<br/>立即 COMMIT 释放 catalog_db 锁
  CatAPI->>InvAPI: 阶段 2：POST /internal/v1/catalog-barriers/books/{uid}/delete-check
  par 并发上架竞争同一投影行锁
    Seller->>InvAPI: POST /api/v1/listings (book_uid)
    Note over InvAPI: create_listing 对 book_catalog_projection<br/>申请 SELECT ... FOR KEY SHARE
  and 删除屏障排他加锁
    Note over InvAPI: check_and_establish_delete_barrier<br/>先幂等插入锚点行，再申请 SELECT ... FOR UPDATE
  end
  alt 情形 A：已存在任何 ACTIVE/INACTIVE 商品
    InvAPI-->>CatAPI: 409 BookHasListings (不立屏障)
    Note over CatAPI: 阶段 3a：校验 catalog_version 一致后<br/>回滚 DELETING -> ACTIVE 并返回 409
    CatAPI-->>Owner: 409 book_has_listings
  else 情形 B：无关联商品
    Note over InvAPI: 置 deletion_barrier=true, deleted_at=now() 并 COMMIT<br/>后续或阻塞中的 create_listing 读到 barrier=true 立即返回 404
    InvAPI-->>CatAPI: 200 BarrierEstablished
    Note over CatAPI: 阶段 3b：同事务 DELETE books + 写缓存失效 Outbox<br/>+ 写 book.deleted.v1 Outbox
    CatAPI-->>Owner: 204 No Content
  else 情形 C：inventory-api 超时或进程崩溃
    InvAPI--xCatAPI: Timeout / 503
    CatAPI-->>Owner: 503 catalog_barrier_unavailable (保持 DELETING)
    CatW->>InvAPI: recover_stuck_deleting_books() 周期重驱阶段 2&3 自动收敛
  end
```

---

### 2.4 普通下单、Persist-First Saga 同步库存预留与 `202` 超时自愈

- **源码入口**：
  - 订单创建与 Saga 恢复：[`services/order/service.py`](../../services/order/service.py)（`OrderService.create_order`、`finalize_reserved_saga`、`recover_next_inflight_saga`）
  - 库存幂等预留账本：[`services/inventory/reservations_service.py`](../../services/inventory/reservations_service.py)（`reserve_stock`、`release_reservation`）
- **涉及表**：
  - `order_db`：`saga_operations`、`orders`、`order_items`
  - `inventory_db`：`listings`、`inventory_reservations`

```mermaid
stateDiagram-v2
  [*] --> IN_FLIGHT_RESERVING: TX1 插入 saga_operations<br/>(buyer_uid, idempotency_key) 唯一约束
  IN_FLIGHT_RESERVING --> ACTIVE_ORDER_RESERVED: 预留 RPC 200 OK -> TX2 写入 orders(PENDING_PAYMENT)<br/>返回 HTTP 201 Created
  IN_FLIGHT_RESERVING --> FAILED: 预留 RPC 明确业务拒绝 (403/404/409)<br/>不污染 orders 表，返回对应 4xx
  IN_FLIGHT_RESERVING --> IN_FLIGHT_UNKNOWN: 预留 RPC 超时 / 5xx / 熔断<br/>绝不盲目释放，返回 HTTP 202 (status=PROCESSING)
  IN_FLIGHT_UNKNOWN --> ACTIVE_ORDER_RESERVED: order-worker 先 GET 探活发现已 RESERVED<br/>或有界重发 POST 成功 -> 晋升正式订单
  IN_FLIGHT_UNKNOWN --> FAILED: order-worker GET 探活发现 REJECTED
  IN_FLIGHT_UNKNOWN --> COMPENSATING_PENDING_RELEASE: 超过重试上限或买家在途取消<br/>写入 ReleaseReservation 取消墓碑 Outbox
  COMPENSATING_PENDING_RELEASE --> CANCELLED_RELEASED: Inventory 写入 RELEASED 墓碑并回执<br/>迟到预留请求将被墓碑 409 拦截
```

**为什么这样设计（核心正确性保证）**：
1. **保持 `orders` 表强业务不变量**：`order_db.orders` 严格保留 `status IN ('PENDING_PAYMENT', 'PAID', 'CANCELLED')` 与 `expires_at NOT NULL` 检查约束（由 `tests/bt3/test_inventory_reservations.py` 实测校验）。未确认预留结果的在途请求仅存在于 `saga_operations` 表中，避免半成品记录污染正式订单统计。
2. **零跨网数据库锁（Persist-First）**：`create_order()`（`services/order/service.py:902-1039`）在短事务 TX1 中通过 `(buyer_uid, idempotency_key)` 唯一冲突检测写入 `saga_operations`，计算确定性 `reservation_id = uuid5(NAMESPACE, f"reserve:{order_uid}")`，随即 **`await session.commit()` 释放数据库连接**，再发起同步 HTTPX `POST /internal/v1/reservations`。
3. **超时绝不盲目补偿 + 取消墓碑（Cancel Tombstone）**：
   - 若预留 RPC 超时，请求可能仍在 `inventory-api` 队列中执行。如果此时盲目失败或无保护放弃，迟到的预留包一旦落地就会产生永久悬挂锁库。
   - 因此 `order-api` 返回 `202 Accepted`（前端 `CheckoutPanel.vue` 与 `OrderDetailView.vue` 保留原幂等键进入指数退避轮询）；`order-worker` 在 `recover_next_inflight_saga()`（`service.py:405-626`）中**必须先调用 `GET /internal/v1/reservations/{rid}` 探明真相**：若已 `RESERVED` 则直接晋升为 `PENDING_PAYMENT` 订单；若 `404` 未落地且超过重试窗口，则发送 `inventory.release_reservation.v1` 在 `inventory_reservations` 表预先种下 `status='RELEASED', cancel_tombstone=true` 墓碑行（配合 `pg_advisory_xact_lock` 串行化同一 `reservation_id`），彻底封死迟到请求扣减库存的可能。

---

### 2.5 支付 Pivot 事务、库存核销、买家取消与超时自动返库

- **源码入口**：
  - 支付/取消/超时裁决：[`services/order/service.py`](../../services/order/service.py)（`confirm_payment:1231-1317`、`cancel_order:1135-1206`、`cancel_next_expired:1208-1229`、`handle_order_reply:629-709`）
  - 库存核销与释放执行：[`services/inventory/reservations_service.py`](../../services/inventory/reservations_service.py)

```mermaid
sequenceDiagram
  autonumber
  actor Buyer as 买家 / 支付回调 / 超时扫描器
  participant Ord as order-api / order-worker
  participant OrdDB as order_db
  participant MQ as RabbitMQ (bt3.commands / bt3.events)
  participant InvW as inventory-worker
  participant InvDB as inventory_db

  Buyer->>Ord: POST /api/v1/orders/{uid}/payments/simulate (携带 HMAC 签名)
  Note over Ord,OrdDB: 单事务 Payment Pivot：<br/>1. SELECT orders ... FOR UPDATE (与取消/超时严格互斥)<br/>2. 校验 PENDING_PAYMENT、未过期、金额一致<br/>3. INSERT order_payments ON CONFLICT (txn_id) DO NOTHING<br/>4. 置 orders.status='PAID', saga.settlement_state='PENDING_COMMIT'<br/>5. 同事务写入 Outbox(inventory.commit_reservation.v1) 并 COMMIT
  Ord-->>Buyer: 200 OK PaymentReceipt (即使此时 RabbitMQ 宕机也立即成功)

  Ord->>MQ: Outbox Relay 发布 inventory.commit_reservation.v1
  MQ->>InvW: bt3.inventory.commands 投递
  Note over InvW,InvDB: TransactionalInboxConsumer 单事务：<br/>1. INSERT inbox_messages 去重<br/>2. 预留 RESERVED -> COMMITTED；普通单扣减 listings.reserved_stock<br/>   (抢购单增加 flash_activities.sold 并扣减 reserved)<br/>3. 写入 Outbox(inventory.reservation_committed.v1)<br/>4. PG COMMIT 成功后发送 basic.ack
  InvW->>MQ: Outbox Relay 发布 inventory.reservation_committed.v1
  MQ->>Ord: bt3.order.replies 投递
  Ord->>OrdDB: 更新 saga_operations -> COMPLETED / COMMITTED
```

**互斥与异常场景闭环**：
- **支付 vs 取消 vs 15 分钟超时竞争**：三者均在 `order_db` 上对同一行 `Order` 执行 `SELECT ... FOR UPDATE`（超时扫描器 `cancel_next_expired` 使用 `FOR UPDATE SKIP LOCKED`），PostgreSQL 行级排他锁保证只有唯一胜出者能修改订单终态，库存绝不会既核销又返库，也绝不会重复返库两次。
- **在途 `PROCESSING` 订单主动取消**：若订单尚处于 `202` `IN_FLIGHT` 阶段买家就点击取消，`cancel_order()`（`service.py:1170-1206`）锁定 `saga_operations` 将步骤置为 `CANCEL_REQUESTED` 并投递 `ReleaseReservation` 墓碑命令；即便此前在途的预留 RPC 刚好返回 `200`，`finalize_reserved_saga()`（`service.py:269-287`）检测到 `CANCEL_REQUESTED` 也会放弃建单并自动补偿释放库存。

---

### 2.6 限时抢购、Redis Lua 原子准入、Stream 消费与跨服务异步落单

- **源码入口**：
  - 抢购准入与 Lua 脚本：[`services/inventory/flash/admission.py`](../../services/inventory/flash/admission.py)（`activate`、`submit`）、[`admit.lua`](../../services/inventory/flash/admit.lua)、[`repair.lua`](../../services/inventory/flash/repair.lua)
  - Stream 消费与本地预留：[`services/inventory/flash/consumer.py`](../../services/inventory/flash/consumer.py)（`StreamConsumer`）、[`services/inventory/flash/service.py`](../../services/inventory/flash/service.py)
  - Order 跨服务建单与冲突拒绝：[`services/order/service.py`](../../services/order/service.py)（`handle_flash_stock_reserved:712-899`）
  - Inventory 结果收敛与失败回补：[`services/inventory/flash/replies.py`](../../services/inventory/flash/replies.py)（`handle_flash_order_reply`）

```mermaid
sequenceDiagram
  autonumber
  actor Buyer as 抢购买家
  participant InvAPI as inventory-api
  participant RCrit as redis-critical (Lua + Stream)
  participant InvW as inventory-worker
  participant InvDB as inventory_db
  participant MQ as RabbitMQ
  participant OrdW as order-worker
  participant OrdDB as order_db

  Buyer->>InvAPI: POST /api/v1/flash-sales/{uid}/purchase (Idempotency-Key + Ed25519 JWT)
  Note over InvAPI: 1. 本地公钥验签 + Redis MGET 鉴权 (0 Auth RPC)<br/>2. 短读 inventory_db 活动状态与代次后立即归还 PG 连接
  InvAPI->>RCrit: EVAL admit.lua (校验时间窗/非自购/一人一单/扣减剩余配额<br/>写入 ledger=PREPARING -> XADD stream -> QUEUED)
  RCrit-->>InvAPI: 返回 QUEUED (若 XADD 半途中断则返回 PREPARING -> 503)
  InvAPI-->>Buyer: 202 Accepted (status=QUEUED, request_id)

  InvW->>RCrit: repair_prepared() 修复悬挂 PREPARING + XAUTOCLAIM / XREADGROUP
  Note over InvW,InvDB: 单事务提交：<br/>1. INSERT flash_requests(PROCESSING)<br/>2. INSERT inventory_reservations(RESERVED) & 活动 available-=1, reserved+=1<br/>3. INSERT Outbox(RABBITMQ: flash.stock_reserved.v1)<br/>提交成功后才执行 ack_processing.lua (XACK)
  InvW->>MQ: 发布 flash.stock_reserved.v1
  MQ->>OrdW: bt3.order.flash_orders 消费
  Note over OrdW,OrdDB: TransactionalInboxConsumer 单事务：<br/>pg_advisory_xact_lock(activity, buyer) 校验一人一单<br/>成功 -> INSERT orders(PENDING_PAYMENT) + order_items + saga(FLASH_ORDER)<br/>       + Outbox(flash.order_created.v1)<br/>冲突 -> Outbox(flash.order_rejected.v1)
  OrdW->>MQ: 发布 flash.order_created.v1 / flash.order_rejected.v1
  MQ->>InvW: bt3.inventory.flash_replies 消费
  Note over InvW,InvDB: CREATED -> flash_requests 置 SUCCEEDED, order_uid=uid + sync_terminal.lua<br/>REJECTED -> 释放预留返还活动 available + return_stock.lua 回补 Redis 配额
  Buyer->>InvAPI: GET /api/v1/flash-sales/requests/{request_id} 轮询结果
  InvAPI-->>Buyer: status=SUCCEEDED, order_uid -> 跳转支付
```

**关键工程细节**：
1. **`PREPARING(503)` 与 `QUEUED/PROCESSING(202)` 严格状态分离**：Lua 脚本若完成了账本占位但 Stream 追加异常，状态停留在 `PREPARING` 并向客户端返回 `503`（提示沿用同一 `Idempotency-Key` 重试），后台 `StreamConsumer.repair_prepared()`（`consumer.py:83-94`）通过 `repair.lua` 幂等补入 Stream，杜绝“扣了 Redis 库存却没有进入消费流”的黑洞。
2. **开放期取消订单回补可抢配额**：若抢购活动仍处于 `ACTIVE` 且代次未变，买家取消未支付抢购单或超时关单时，`inventory-worker` 释放 `inventory_db` 预留后还会写入 `LOCAL_CELERY` 通道的 `flash.stock.return` 事件，异步执行 `return_stock.lua` 将配额回补至 `redis-critical` 供其他买家继续抢购；若活动已关闭或已切换新代次，则自动归还至普通商品 `listings.stock`。

---

### 2.7 活动关闭围栏、代次切换重建与跨库库存守恒对账

- **源码入口**：[`services/inventory/flash/maintenance.py`](../../services/inventory/flash/maintenance.py)（`maintain:193-274`、`differences:64-78`、`audit:36-61`）、[`services/order/reconciliation.py`](../../services/order/reconciliation.py)

1. **防过早结算的可重入关闭围栏（`ACTIVE -> CLOSING -> CLOSED`）**：
   - 卖家或管理员关闭活动时，`maintain(..., close=True)` 先将活动状态持久化为 `CLOSING`，在 Redis 打上围栏阻止新请求准入，并将 Stream/Ledger 中尚未进入 PG 预留的排队请求标记为 `FAILED(activity_closed)`。
   - **关键跨服务安全闸门**（`maintenance.py:232-263`）：在四服务架构下，可能仍有少量 `flash_requests` 处于 `PROCESSING`（已扣减 `inventory_db` 预留，正在等待 `order-worker` 创建订单并回传 `flash.order_created.v1`）。`maintain()` 会先等待在途消息收敛，若超时仍存在 `PROCESSING` 记录，还会主动调用 `GET /internal/v1/orders/{req_uid}/summary` 自愈丢失的回执；若仍有未决项则返回 `503 FlashUnavailable` 保持 `CLOSING`（可安全重入重试），**绝不在跨服务订单未决时提前回收 `available` 库存**。
   - 确认 `still_processing == 0` 且四项本地守恒差值为 `0` 后，才执行 `settle_closed_stock()` 将剩余 `available` 划回 `listings.stock` 并置为 `CLOSED`。
2. **关键 Redis 故障后的代次递增重建（`PAUSED -> generation + 1 -> ACTIVE`）**：
   - 当 `submit()` 检测到 `redis-critical` 异常时，立即将活动置为 `PAUSED`（`admission.py:151-160`）。
   - Redis 恢复后，运维调用 `maintain(..., close=False, generation=g)` 校验无在途 `PROCESSING` 请求与守恒无误后，将 `activity.generation` 自增为 `g + 1`，根据 `inventory_db` 权威剩余配额与已成交买家集合重新预热全新命名空间键 `SaleKeys(uid, g + 1)` 并恢复 `ACTIVE`。旧代次残留在队列中的延迟消息因代次不匹配被幂等忽略，避免双花。
3. **六项跨库库存守恒对账等式（验收强制要求全部 `= 0`）**：
   - `quota_difference = quota - available - reserved - sold - returned`
   - `reserved_difference = activity.reserved - SUM(inventory_reservations.quantity WHERE status='RESERVED')`
   - `sold_difference = activity.sold - SUM(inventory_reservations.quantity WHERE status='COMMITTED')`
   - `listing_difference = listing.flash_stock - SUM(open_activities.available + open_activities.reserved)`
   - `order_pending_difference = activity.reserved - COUNT(order_db.orders WHERE status='PENDING_PAYMENT')`
   - `order_paid_difference = activity.sold - COUNT(order_db.orders WHERE status='PAID')`

---

### 2.8 服务故障隔离、熔断隔舱、消息恢复与分布式链路追踪

- **源码入口**：
  - HTTPX 弹性客户端与熔断隔舱：[`libs/bt_common/http_client.py`](../../libs/bt_common/http_client.py)、[`libs/bt_common/resilience.py`](../../libs/bt_common/resilience.py)
  - RabbitMQ Outbox / Inbox / DLQ：[`libs/bt_common/messaging.py`](../../libs/bt_common/messaging.py)
  - OpenTelemetry 追踪：[`libs/bt_common/tracing.py`](../../libs/bt_common/tracing.py)、[`libs/bt_common/telemetry.py`](../../libs/bt_common/telemetry.py)

1. **超时预算 + 安全重试 + 三态熔断 + 并发隔舱**：
   - `InternalHTTPClient` 为每次内部调用强制绑定 `TimeoutProfile(connect, read, write, pool, total)`，且**仅对幂等读（`GET`/`HEAD`）或显式声明 `idempotent=True` 的请求允许最多 `<= 2` 次带抖动重试**；普通预留 `POST` 不做盲目瞬时重试，避免慢上游堆积。
   - 每个 `(caller_service, target_service)` 对独占一个 `ConcurrencyBulkhead`（默认并发上限 `16`，获取超时 `50ms`）与三态 `CircuitBreaker`（连续 `5` 次网络/`5xx` 故障开启 `OPEN` `10s`，随后放行最多 `2` 个 `HALF_OPEN` 探针，连续成功 `2` 次闭合 `CLOSED`）。
   - **`4xx` 业务响应免疫**（`resilience.py:6`）：库存不足（`409`）、未找到（`404`）、无权限（`403`）均视为健康业务应答，重置连续失败计数，绝不误触发熔断。
2. **Broker 断连重连与死信闭环**：
   - `RabbitMQOutboxRelay` 使用 `publisher_confirms=True` 与 `on_return_raises=True`（`mandatory=True`），未收到 `Basic.Ack` 或无绑定队列退回时保留 `PENDING` 指数退避重试，耗尽上限转入 `FAILED` 供 `replay_failed_outbox_event()` 重放。
   - `TransactionalInboxConsumer` 在单进程内使用持久 `queue.iterator()` 配合停止信号协程，避免空闲轮询空转（实测将 RabbitMQ 容器 CPU 压降至 `1.50%`）；当同一 `(consumer, message_id)` 出现不同 `payload_hash` 或处理器抛出 `PermanentMessageError` / 重试耗尽时，`message.reject(requeue=False)` 经死信交换机 `bt3.dlx` 路由至独立持久化 `*.dlq`。
3. **跨同步与异步边界的 W3C 链路追踪**：
   - HTTP 请求与内部 HTTPX 调用自动注入/提取标准 W3C `traceparent` 头。
   - 异步跨事务边界（Outbox 表落盘、RabbitMQ 消息头、Redis Stream 字段）显式持久化上游 `traceparent`，下游 Worker 消费时通过 `start_span(..., parent_traceparent=upstream_tp, link_traceparent=upstream_tp)` 建立父子关联与 `FOLLOWS_FROM` Span Link，在 Jaeger 中完整串联如“抢购准入 -> Stream 预留 -> Outbox 发布 -> Order Inbox 建单 -> Outbox 回执 -> Inventory Inbox 收敛”的 6-Span 全链路（且当 OTel Collector 关闭时自动 Fail-Open，零阻塞业务）。

---

## 第三部分：核心技术栈职责与工程对比辨析

### 3.1 RabbitMQ 与 Redis Stream 的职责区分

| 对比维度 | Redis Stream（`redis-critical`） | RabbitMQ 3.13（`bt3.events` / `bt3.commands` / `bt3.dlx`） |
| --- | --- | --- |
| **使用位置** | `inventory` 服务内部（`inventory-api` -> `inventory-worker`） | 跨微服务边界（`auth`/`catalog`/`inventory`/`order` 之间） |
| **解决的问题** | 限时抢购毫秒级入口削峰：与 `admit.lua` 在**同一个 Redis 实例同一次原子 Lua 脚本**内完成配额扣减与 `XADD` 入队 | 跨独立数据库的领域事件广播、异步命令投递、重试退避与持久化死信隔离 |
| **为什么不能互换** | 若抢购入口直接写 RabbitMQ，无法与 Redis 库存扣减做成单原子操作，高并发下会出现“扣了配额但发 MQ 失败”的不一致 | Redis Stream 缺乏 Topic/Direct 多队列路由、Publisher Confirm 强制路由检测以及标准 DLX 死信拓扑，不适合多服务解耦编排 |

### 3.2 Celery 与原生 `asyncio` Worker 的职责区分

- **Celery（仅 `auth-worker` 使用）**：承接 `auth_db` 中 `channel='LOCAL_CELERY'` 的注册验证邮件、密码重置邮件与安全状态位异步同步任务（`--pool=threads --concurrency=2`，按需惰性加载 SMTP 组件，稳态内存约 `160 MiB`）。邮件发送属于典型的独立无状态 I/O 任务队列场景，复用成熟 Celery 重试调度即可。
- **原生 `asyncio` Worker（`catalog-worker`、`inventory-worker`、`order-worker`）**：需要在**单个 Python 事件循环内同时驱动多个长连接协程**（RabbitMQ `aio_pika` 事务 Inbox 消费者、PostgreSQL `asyncpg` Outbox Relay、Redis Stream 消费者、Saga 超时恢复器与订单过期扫描器），原生协程共享同一个有界 `asyncpg` 连接池（`pool_size=2, max_overflow=1`），内存仅 `75–87 MiB`/容器，且具备精确的 `SIGTERM` 事务排空控制。

### 3.3 事务 Outbox 与幂等 Inbox 的协同关系

- **事务 Outbox（发送端保证“至少发出去一次”）**：解决“本地数据库提交成功，但进程在发 MQ 前崩溃导致下游永远收不到通知”的双写不一致问题。业务表更新与 `outbox_events(PENDING)` 插入位于**同一个 PostgreSQL 本地事务**中。
- **事务 Inbox（接收端保证“重复投递只生效一次”）**：因为 Outbox 遇到网络超时重发会产生重复消息，接收端必须在 `TransactionalInboxConsumer` 中将 `INSERT INTO inbox_messages(consumer, message_id, payload_hash) ON CONFLICT DO NOTHING` 与下游业务表修改放在**同一个本地事务**内提交，且**必须在 `session.commit()` 之后才调用 `message.ack()`**。Outbox 管“不丢”，Inbox 管“不重”，二者组合实现跨库最终一致。

### 3.4 Persist-First Saga 与 PostgreSQL 本地事务的边界

- **PostgreSQL 本地 ACID 事务**：始终是单个微服务内部的强一致基石（例如 `inventory_db` 内的条件扣减库存、`order_db` 内的 Payment Pivot 锁定订单写入支付单）。压测实验 `E3a` 证实单库本地事务吞吐是跨服务 Saga 的 `3.57×`。
- **Persist-First Saga**：仅在必须跨越 `order_db` 与 `inventory_db` 两个物理隔离数据库时引入，通过“本地短事务记账 -> 无锁同步幂等 RPC -> 异步命令结算/补偿 + 取消墓碑”替代阻塞性两阶段提交（2PC/XA），在不持有跨网数据库行锁的前提下保证跨库库存守恒。

### 3.5 `redis-cache` 与 `redis-critical` 的双实例隔离

- **`redis-cache`（可丢弃加速层）**：配置 `maxmemory-policy allkeys-lru`、关闭持久化，承载书目详情缓存、负缓存、ZSet 热门榜与 HLL 日 UV。容量满自动淘汰冷键，整机宕机时服务保持就绪并有界回源 PG。
- **`redis-critical`（关键状态层）**：配置 `maxmemory-policy noeviction` + `appendonly yes`（每秒 AOF），承载 JWT 会话/JTI 吊销表、`security_version` 版本水位、认证限流器、抢购 Lua 原子账本与 Redis Stream。若与缓存混用同一实例，热门书目缓存膨胀触发 LRU 驱逐可能误删吊销黑名单或抢购账本，造成越权或超卖风险；当 `redis-critical` 不可用时，鉴权与抢购严格执行 **Fail-Closed（`503`）**。

### 3.6 Nginx 网关与内部 HTTPX 客户端的职责区分

- **Nginx 网关（南北向入口治理）**：面向不可信公网/浏览器流量，负责静态资源托管、路径路由、IP 速率限制、请求体大小限制、剥离伪造内部头及屏蔽 `/internal/*` 与 `/metrics`。
- **内部 HTTPX 客户端（东西向服务间治理）**：面向 `bt3_internal` 网络内的受控服务调用（如 `order -> inventory`、`catalog -> inventory`、`auth -> catalog`），负责注入 HMAC 签名与 W3C `traceparent`、执行分阶段超时、幂等重试、三态熔断与并发隔舱隔离。

### 3.7 用户 Ed25519 JWT 与服务间 HMAC 签名的双轨认证

- **用户认证（Ed25519 非对称 JWT）**：私钥**仅存在于 `auth-api`**，其余三个服务只挂载公钥（`PublicKeyRing`）。即使某个下游服务容器被攻破，攻击者也无法伪造任何用户的 JWT（且 `ALLOWED_ASYMMETRIC_ALGS = {"EdDSA", "RS256"}` 严格拒绝 `HS256`/`none` 算法混淆攻击）。
- **内部服务认证（HMAC-SHA256 请求签名）**：[`libs/bt_common/internal_auth.py`](../../libs/bt_common/internal_auth.py) 对串接载荷 `bt3.internal.v1:{caller}:{METHOD}:{path}:{timestamp}:{sha256(body)}` 计算签名并校验 `±60s` 时间窗与允许调用方白名单（`allowed_services`），防止脱离用户上下文的后台 Worker 调用或篡改请求体参数。

### 3.8 OpenTelemetry、Jaeger、Prometheus 与 Grafana 的分工协作

- **OpenTelemetry SDK & Collector**：嵌入四个 API 与 Worker 进程，统一采集跨 HTTP、HTTPX、Outbox/Inbox 与 Redis Stream 的分布式 Span（自动脱敏密码/Token 属性），经 `otel-collector` 批处理转发，采集端异常时自动 Fail-Open。
- **Jaeger**：存储并可视化单笔请求（如某次 `202` 抢购或某笔超时恢复订单）跨越多个服务与消息队列的精确耗时瀑布图与因果链接（Span Links）。
- **Prometheus**：周期拉取各服务 `/metrics` 端点（严格遵循低基数标签规范，不含 `user_id`/`order_id`），评估 11 条业务与基础设施告警规则（如 DLQ 非空、BLOCKED Saga、库存守恒差值非零、熔断器打开、Outbox 积压）。
- **Grafana**：聚合展示 `booktrade-bt3-ops` 十面板运维大盘，直观区分 **HTTP `202` 抢购受理速率** 与 **PostgreSQL 权威落单 TPS**、端到端分位延迟、队列积压及跨服务守恒指标。
