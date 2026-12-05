# BT3-M1 执行与验收报告（Monorepo 网关底座与 Auth/Catalog 渐进拆分）

> 分支：`microservices`（固定 Worktree `D:\Code\fastapi\fastapi-beyond-CRUD`，保留 `main` 于 `47f063fbd25d38f632bd9702ff94d8e5803613dd` 不动，保留所有原未跟踪文件，未执行 `git push`）。
> 授权范围：`BT3-M1-T1`、`BT3-M1-T2`、`BT3-M1-T3`（未提前进入 `M2–M6`，未执行全量性能压测）。

---

## 1. 三项任务验收状态与交付边界

| 任务 ID | 状态 | 核心交付物 | 实测验收摘要 |
|---|---|---|---|
| **BT3-M1-T1** | **PASS** (`28aa5b4`) | `libs/bt_common/`、`services/{auth,catalog,compat}`、`deploy/bt3/`（六库六非超级用户 PostgreSQL 初始化、Nginx 1.28 动态 `resolve` 网关 `:18180`）、`scripts/bt3_stack.py` | 8/8 单测与实容器集成通过；6/6 PG 跨库连接拒绝；`/metrics` 与 `/internal/*` 外网 404；伪造 `X-Internal-*` 经容器日志证实剥离；内网 HMAC HTTPX 客户端通过；`compat-api` 强重建后动态 DNS 自动恢复 |
| **BT3-M1-T2** | **PASS** (`602a7b3`) | `services/auth/`、`auth_db` (`bt3_auth`, Alembic `bt3_auth_0001`)、Ed25519 (`EdDSA`) 非对称签发与 `kid` 密钥环、Redis 安全状态校验 (`MGET`)、`auth-worker`、稳定 `/internal/v1/catalog/users/{uid}/contributions` 契约 | 12/12 实测通过；注册/验证/登录/并发刷新轮换、零 `compat_db.users` 双写、`/auth/me` 跨服务聚合；密码重置/注销/角色变更/账号封禁实时跨服务撤销；停 `auth-api` 下游仍 200（零 Auth RPC）；停 `redis-critical` 严格 fail-closed 503；私钥隔离与 `auth-worker` 探针 `1.0` |
| **BT3-M1-T3** | **PASS** (`557f578`) | `services/catalog/`、`catalog_db` (`bt3_catalog`, Alembic `bt3_catalog_0001`)、独立 `CATALOG_TELEMETRY_SECRET`、详情缓存租约/热榜 ZSet/日 UV HLL、`catalog-worker`、`compat_db` 最小读投影与三阶段书目删除屏障 | 16/16 实测全绿；全量书目/书评/标签/收藏/热榜/UV 迁移至 `catalog_db`（零 `compat_db.books` 双写）；`/auth/me` 仅改环境变量无缝切换至 `catalog-api`；`redis-cache` 下线不影响就绪且热榜优雅降级 `available=false`；10 轮高并发“删书 + 双卖家同时上架”零孤儿商品；`ACTIVE`/`INACTIVE` 商品均拦截删书返 `409`；滞留 `DELETING` 崩溃恢复与 `compat-api` 断连收敛全通 |

---

## 2. 当前服务架构、数据库归属与网关路由

### 2.1 唯一权威写入所有权（零跨库直接访问、零无保护双写）

| 服务 | 容器 | 权威数据库 / 非超级用户角色 | 独立 Alembic Head | 唯一写入表 | 依赖的只读凭据 / Redis |
|---|---|---|---|---|---|
| **Auth** | `auth-api`, `auth-worker` | `auth_db` / `bt3_auth` | `bt3_auth_0001`（61 行离线 DDL） | `users`, `outbox_events`, `inbox_messages` | 仅 `auth-api` 挂载 Ed25519 私钥；`redis-critical`（安全态/限流/Celery） |
| **Catalog** | `catalog-api`, `catalog-worker` | `catalog_db` / `bt3_catalog` | `bt3_catalog_0001`（104 行离线 DDL） | `books`, `tags`, `book_tags`, `reviews`, `book_favorites`, `outbox_events`, `inbox_messages` | 仅只读公钥 + `CATALOG_TELEMETRY_SECRET`；`redis-critical`（验签安全态）+ `redis-cache`（详情缓存/热榜/UV） |
| **Compat (Trade 过渡层)** | `compat-api` | `compat_db` / `bt3_compat` | `f620a0010007` + `bootstrap.py` | `listings`, `orders`, `order_items`, `order_payments`, `flash_activities`, `flash_requests` + 最小本地只读投影 (`book_catalog_projection`, `seller_projection`) | 仅只读公钥；`redis-critical`（验签安全态）；**不写入** `users` 或 `books` |

- PostgreSQL 侧已对 `auth_db`、`catalog_db`、`compat_db`、`trade_db`、`inventory_db`、`order_db` 全部执行 `REVOKE ALL ON DATABASE ... FROM PUBLIC`，实测 6 组跨库连接均被 PostgreSQL 原生拒绝（`permission denied for database`）。
- 交易域（`listings`、`orders`、`flash_sales`）写入权保留在 `compat_db`，**未提前切换至 `trade_db` / `inventory_db` / `order_db`**，亦未改动原 `BookTrade-Demo` (`booktrade_demo`) 与 `.env.test` (`booktrade_test`)，严格遵守“完整异步同步未就绪前不得切换相关交易与演示数据写入权”。

### 2.2 Nginx 1.28 动态网关路由（`127.0.0.1:18180`）

| 优先级 / 路径规则 | 上游 | 安全策略 |
|---|---|---|
| `= /metrics`, `= /internal`, `^~ /internal/` | 网关直接 `404` | 严禁外部访问监控与服务间内部接口 |
| `= /health/live`, `= /health/ready` | 网关本地 `200` | 隔离单下游故障；各服务独立暴露 `/internal/health/ready` |
| `^~ /api/v1/flash-sales/orders/` | `bt3_order` (`compat-api:8000`) | 精确优先拦截，M2 切 `trade-api`，M3 切 `order-api` |
| `= /api/v1/orders`, `^~ /api/v1/orders/` | `bt3_order` (`compat-api:8000`) | M2 切 `trade-api`，M3 切 `order-api` |
| `= /api/v1/listings`, `^~ /api/v1/listings/`, `= /api/v1/flash-sales`, `^~ /api/v1/flash-sales/` | `bt3_inventory` (`compat-api:8000`) | M2 切 `trade-api`，M3 切 `inventory-api` |
| `^~ /api/v1/auth/` | `bt3_auth` (`auth-api:8000`) | M1-T2 已切换 |
| `/api/v1/{books,reviews,tags,favorites,analytics}` | `bt3_catalog` (`catalog-api:8000`) | M1-T3 已切换 |
| 全局转发前头净化 | 所有代理路由 | 强制清空 `X-Internal-Service`, `X-Internal-Token`, `X-Internal-Timestamp`, `X-Internal-Signature` |

### 2.3 已冻结并落地的服务间稳定内部契约

| 方向 | 路径 | 用途 | 演进兼容性 |
|---|---|---|---|
| `Auth -> Catalog` | `GET /internal/v1/catalog/users/{uid}/contributions` | `/api/v1/auth/me` 聚合用户书目与书评摘要 | T2 由 `compat-api` 承载，T3 切至 `catalog-api`，`services/auth` 零代码改动 |
| `Catalog -> Trade/Compat` | `POST /internal/v1/catalog-barriers/books/{uid}/delete-check` | 书目删除阶段二：`book_catalog_projection` `FOR UPDATE` 行锁 + `listings` 存在检查 + `deletion_barrier=true` | M2 原样迁入 `services/trade`，M3 原样下沉 `services/inventory` |
| `Trade/Compat -> Catalog` | `GET /internal/v1/catalog/books/{uid}` | 上架本地未命中投影时的只读兜底拉取（`DELETING` 书目返 404） | 与 V2 契约 1.3 一致 |
| `Any -> Auth` | `GET /internal/v1/auth/users/{uid}/status` | 高敏管理操作实时复核 & 卖家投影缺省拉取 | 高频普通请求与抢购严禁调用 |

---

## 3. 数据迁移、业务回归与鉴权安全验收

1. **BT3 微服务自动化套件（16/16 passed）**：
   - `tests/bt3/test_bt_common.py`（4 passed）：Ed25519 签验、`kid` 密钥轮换、拒绝 `HS256` 算法混淆、Redis 安全态（`session`/`jti`/`user_ver`/`user_disabled`/stale-socket 单次重连/持续故障 503）、HMAC 内部签名与 `InternalHTTPClient` 连接池/硬超时/安全 GET 重试。
   - `tests/bt3/test_m1_t1_gateway_integration.py`（4 passed）：PostgreSQL 6 组跨库权限拒绝、网关 404 拦截与伪造头日志核验、内网 HTTPX 调用、容器重建动态 DNS 恢复。
   - `tests/bt3/test_m1_t2_auth_integration.py`（4 passed）：私钥隔离与 `auth-worker` 探针 `1.0`、完整注册/验证/登录/并发刷新轮换与 `/auth/me` 聚合、**密码重置 + 注销 + 角色变更 + 账号封禁**跨服务实时撤销、停 `auth-api` 零 RPC 验证、停 `redis-critical` fail-closed `503` 与重启自愈。
   - `tests/bt3/test_m1_t3_catalog_integration.py`（4 passed）：`catalog-api`/`catalog-worker` 无 Auth 私钥与 `JWT_SECRET`、`catalog-worker` 存活指标、完整书目/ISBN 查重/可空页数与年份精度/标签/书评/收藏/热榜 ZSet/UV 权限与关闭态/跨服务下单与取消、`redis-cache` 离线保护与降级、**书目删除屏障**（`ACTIVE`/`INACTIVE` 均返 `409`、10 轮高并发删书+双上架零孤儿商品、`DELETING` 滞留两分支崩溃恢复、`compat-api` 断连后自动收敛）。
2. **实测发现并修复的真实工程缺陷**：
   - `auth-worker` 初始 Celery prefork 模式实测 RSS 达 `203.1 MiB / 224 MiB`（90.7%）；切换为 `--pool=threads --concurrency=2` 后降至 `173.4 MiB / 224 MiB`（77.4%），消除 OOM 风险并保持并发度与探针 `1.0`。
   - `redis-critical` 重启故障演练暴露空闲服务连接池复用到死 TCP socket 时首次 `MGET` 误返 503；已在 `bt_common/auth_verify.py` 的 `0.5s` 总超时预算内加入针对 `RedisConnectionError` 的单次重连（持续断连仍严格 fail-closed 返回 503），并补充单测覆盖。
3. **既有基线与前端回归（零破坏）**：
   - 离线迁移 SQL 全部通过：单体 `migrations` (`f620a0010007`)、`services/auth` (`bt3_auth_0001`, 61 行)、`services/catalog` (`bt3_catalog_0001`, 104 行)。
   - 单体无库单测 `27 passed, 1 skipped`；前端 `typecheck`、`eslint`、Vitest `38 passed` 全绿；`ruff check` 零错误；`validate_release.py`、12 项发布与秘密扫描单测及 `release_check.py --history` 全部通过（0 敏感凭据发现）。

---

## 4. 实际容器内存、数据库连接数与服务状态（对照 M0 预算）

实测快照（9 个常驻运行容器 + 3 个已完成 `Exited (0)` 迁移容器）：

| 容器 | 状态 | 实测 RSS | M0 配额 (`mem_limit`) | 占用率 |
|---|---|---:|---:|---:|
| `booktrade-bt3-postgres-1` | Up (healthy) | `71.27 MiB` | `320 MiB` | 22.3% |
| `booktrade-bt3-redis-critical-1` | Up (healthy) | `5.53 MiB` | `192 MiB` | 2.9% |
| `booktrade-bt3-redis-cache-1` | Up (healthy) | `3.89 MiB` | `96 MiB` | 4.1% |
| `booktrade-bt3-gateway-1` | Up (healthy) | `16.49 MiB` | `64 MiB` | 25.8% |
| `booktrade-bt3-auth-api-1` | Up (healthy) | `83.11 MiB` | `160 MiB` | 51.9% |
| `booktrade-bt3-auth-worker-1` | Up (healthy) | `173.40 MiB` | `224 MiB` | 77.4% |
| `booktrade-bt3-catalog-api-1` | Up (healthy) | `73.87 MiB` | `160 MiB` | 46.2% |
| `booktrade-bt3-catalog-worker-1` | Up (healthy) | `66.18 MiB` | `144 MiB` | 46.0% |
| `booktrade-bt3-compat-api-1` | Up (healthy) | `98.32 MiB` | `160 MiB` | 61.5% |
| **合计（9 运行容器）** | **9/9 Healthy** | **`592.06 MiB`** | **`1,520 MiB`**（M0 最终 13 容器预算 `2,224 MiB`） | **39.0%** |

- **PostgreSQL 连接实测**：`max_connections = 150`；空闲应用连接合计 **7**（`auth_db/bt3_auth=3`, `catalog_db/bt3_catalog=3`, `compat_db/bt3_compat=1`），理论连接池上限 `30`（远低于 M0 常态上限 `44` / 峰值上限 `64`）。
- **WSL2 宿主保护**：WSL2 总内存 `6.6 GiB`，当前可用 `4.6 GiB`；8 个 `adaptive-rag-*` 容器全部 `Up 19 hours (healthy)` 零受扰；`BookTrade-Demo` 计划任务保持 `Disabled`、`WSL-Docker-Host` 保持 `Running`。

---

## 5. 契约核实记录（M3 Saga，仅核实未提前实现）

依据本阶段补充要求，冻结 **BT3-M3-T2 普通下单 Saga 契约修订（V2.0 -> V2.1 核实条款）**：
- `order_db.orders` **保持原有严格字段与检查约束**（`status IN ('PENDING_PAYMENT', 'PAID', 'CANCELLED')`、`expires_at NOT NULL AND expires_at > created_at`、正式订单必有 `order_items`），**不无必要地放宽 `orders` 表字段约束**。
- 未决普通下单请求由独立的 `order_db.saga_operations` 承载：先在 `order_db` 本地短事务中以 `(buyer_uid, idempotency_key)` 唯一约束抢占 `saga_operations` 记录（生成确定性 `order_uid` 与 `reservation_id`、记录 `request_hash`、`status='IN_FLIGHT'`），再发起 `POST /internal/v1/reservations` 同步幂等预留 RPC：
  - 预留成功：同事务创建正式 `orders(PENDING_PAYMENT)` + `order_items` 并推进 `saga_operations`，返回 `201 Created`；
  - 明确业务拒绝：更新 `saga_operations(status='FAILED', failure_code=...)`（不污染 `orders` 表）并透传原 `404/409`；
  - RPC 超时/5xx 未知路径：保持 `saga_operations(IN_FLIGHT)` 返回 `202 Accepted`（`GET /api/v1/orders/{order_uid}` 优先查 `orders`，未创建时由 `saga_operations` 合成 `PROCESSING`/`FAILED` 响应视图），由后台 Saga 恢复器收敛。
- 本条款在 M1 仅完成契约核实与文档归档，**未提前实现任何 M3 代码**。

---

## 6. 未解决的依赖、风险与 M2 实施入口

1. **书目/用户元数据变更的持续异步投影同步（待 M2-T1 / M2-T2）**：
   - M1-T3 已在 `compat_db` 前置最小 `book_catalog_projection` 与 `seller_projection`，保障了上架缺省拉取（`GET /internal/v1/catalog/books/{uid}`、`GET /internal/v1/auth/users/{uid}/status`）与删书屏障行锁互斥；
   - 但在 RabbitMQ 双通道 Outbox/Inbox（`M2-T1`）与事件驱动投影消费（`M2-T2`）落地前，**已上架书目后续执行 `PATCH /api/v1/books/{uid}` 修改元数据不会自动异步推送更新 `compat_db.book_catalog_projection`**（遵循零无保护双写原则，严禁同步 HTTP 双写）。因此原演示库快照迁移与 `compat-api` 全面退场严格留待 `M2-T2`/`M2-T3`。
2. **`auth-worker` 内存观察**：当前 `173.4 MiB / 224 MiB`（77.4%），处于安全区间但余量相对其他容器较紧；M2 接入 RabbitMQ 时需避免在 `auth-worker` 内新增重进程，维持单协程/线程模型并在 M5 压测下复核峰值。
3. **M2 实施入口（需用户明确授权 `BT3-M2` 后启动）**：
   - 第一步：`BT3-M2-T1` — 在 `deploy/bt3/compose.bt3.yml` 部署隔离 `rabbitmq:3.13-alpine`（`mem_limit: 256m`，声明持久化 `bt3.events` / `bt3.commands` / `bt3.dlx` 与 `*.dlq`），落地 `RABBITMQ`（Publisher Confirm + `mandatory`）与 `LOCAL_CELERY` 双通道 Outbox 及消费端 `(consumer, message_id)` 同事务 Inbox。
   - 第二步：`BT3-M2-T2` — 拆分 `services/trade` (`trade_db`)，接入 `book.upserted.v1` / `book.deleted.v1` / `user.upserted.v1` 单调版本投影同步、投影重建与对账工具，继承 M1-T3 书目删除屏障。
   - 第三步：`BT3-M2-T3` — 只读快照迁移、全量对账与下线 `compat-api`。
