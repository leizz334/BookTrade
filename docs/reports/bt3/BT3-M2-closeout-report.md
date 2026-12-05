# BT3-M2 执行与验收报告（RabbitMQ 双通道可靠消息、Trade 独立服务与读投影切换）

> 分支：`microservices`（固定 Worktree `D:\Code\fastapi\fastapi-beyond-CRUD`，保留 `main` 于 `47f063fbd25d38f632bd9702ff94d8e5803613dd` 不动，保留所有原有未跟踪文件、演示数据卷与 Adaptive-RAG 服务，未执行 `git push`）。
> 授权范围：`BT3-M2-T1`、`BT3-M2-T2`、`BT3-M2-T3`（未提前进入 `M3–M6`，未执行完整 Locust 性能压测）。

---

## 1. 三项任务验收结果与 Git 提交

| 任务 ID | 状态 | 核心交付物 | 实测验收摘要 |
|---|---|---|---|
| **BT3-M2-T1** | **PASS** (`e52754a`) | 隔离 `rabbitmq:3.13-alpine` (`vhost=bt3`)、`aio-pika==9.5.8`、`libs/bt_common/messaging.py`（V2 信封、Publisher Confirm + `mandatory=True` 不可路由检测、双通道 `RABBITMQ`/`LOCAL_CELERY` Outbox、同事务 `TransactionalInboxConsumer`、有限退避/DLQ/审计重放）、Auth/Catalog 领域事件同事务写入与既有 Worker 复用中继 | `tests/bt3/test_m2_t1_messaging.py` 5/5 通过；覆盖双通道隔离（`PUBLISHED` 仅代表可靠投递不代表业务完成、消除 120s 误重投）、`mandatory` `Basic.Return` 检测与 Outbox 重放、真实 RabbitMQ 停机重启恢复、Confirm 丢失处理、消费提交前崩溃回滚与提交后 ACK 前崩溃重投去重、同 ID 异载荷/畸形/重试耗尽进 `*.dlq` 与授权重放，以及 Auth/Catalog 真实事件经 `bt3.events` 投递 |
| **BT3-M2-T2** | **PASS** (`0416199`) | 独立 `services/trade/` 与 `trade_db`（`bt3_trade` 非超级用户、独立 `TradeBase` MetaData、Alembic `bt3_trade_0001` 在线/离线 188 行 DDL、零跨库外键）、版本化 `book_catalog_projection`/`seller_projection`、`trade-worker`（单协程循环整合 RabbitMQ Inbox + 本地 `flash.stock.return` Outbox + 订单到期扫描 + 按需抢购 Stream）、Auth/Catalog 游标分页只读快照接口、`services/trade/projections_cli.py` 重建与对账工具 | `tests/bt3/test_m2_t2_trade_projections.py` 2/2 通过；覆盖 RabbitMQ 端到端投影同步、迟到旧版 `v1` 拒覆盖 `v2`、并发重叠重建旧快照 `v2` 不覆盖在线 `v3`、本地损坏/缺行/孤儿 `reconcile` 退 1 → `rebuild` → 退 0、删书屏障行锁 409/200 及高版本 `v99` 无法复活已删书目、单查询商品搜索筛选排序分页、订单幂等/HMAC 支付/6 并发防超卖/取消与过期/不可变 `book_title` 快照，以及抢购 Lua+Stream+关闭守恒全 0 |
| **BT3-M2-T3** | **PASS** (`7a3b22c`) | `scripts/bt3_migrate_snapshot.py`（`REPEATABLE READ, READ ONLY` 只读快照迁移、Fail-Stop 前置与对账）、Nginx 网关全面切换（`listings`/`orders`/`flash-sales` → `trade-api`）、Catalog `TRADE_INTERNAL_BASE_URL` → `trade-api`、安全下线 `compat-api`/`compat-migrate`、全面业务回归与复用原 194 项单体测试场景套件 | 最终全量 `tests/bt3/` **31/31 passed（342.90s）**；实测 `compat-api`/`compat-migrate` 容器零残留、未知根路径 404；只读快照迁移验证 Fail-Stop 前置门禁（未排空 Outbox / 在途抢购请求均非零中止）、`ON CONFLICT DO NOTHING` 重复迁移零新增零覆盖与严格对账（行数、金额总和、4 项库存/抢购守恒、投影指纹）；跨服务故障隔离（停 Catalog 订单/取消仍 200，停 Trade 书目/收藏/`/auth/me` 仍 200）及 12 并发抢单/8 并发同键幂等/取消与支付互斥/抢购 Outbox 返库与代次恢复全绿 |

---

## 2. 三服务最终架构、数据库所有权与网关路由

### 2.1 三服务唯一权威写入所有权（零跨库访问、零无保护双写）

| 服务 | 运行容器 | 权威数据库 / 非超级用户角色 | 独立 Alembic Head | 唯一写入表 | 依赖的 Redis / MQ 与秘钥边界 |
|---|---|---|---|---|---|
| **Auth** | `auth-api`, `auth-worker` | `auth_db` / `bt3_auth` | `bt3_auth_0001`（61 行） | `users`, `outbox_events`, `inbox_messages` | 仅 `auth-api` 挂载 Ed25519 私钥；`redis-critical`（安全态/限流/Celery）+ `rabbitmq`（发布 `user.upserted.v1`） |
| **Catalog** | `catalog-api`, `catalog-worker` | `catalog_db` / `bt3_catalog` | `bt3_catalog_0001`（104 行） | `books`, `tags`, `book_tags`, `reviews`, `book_favorites`, `outbox_events`, `inbox_messages` | 仅只读公钥 + `CATALOG_TELEMETRY_SECRET`；`redis-critical`（验签安全态）+ `redis-cache`（详情缓存/热榜/UV）+ `rabbitmq`（发布 `book.upserted.v1`, `book.deleted.v1`） |
| **Trade** | `trade-api`, `trade-worker` | `trade_db` / `bt3_trade` | `bt3_trade_0001`（188 行） | `listings`, `orders`, `order_items`, `order_payments`, `flash_activities`, `flash_requests`, `book_catalog_projection`, `seller_projection`, `outbox_events`, `inbox_messages` | 仅只读公钥 + `SIMULATED_PAYMENT_SECRET`；`redis-critical`（验签安全态 + 抢购 Lua/Stream）+ `rabbitmq`（消费 `bt3.trade.projections`）；**保留 M2 本地订单/库存事务，不提前实施 M3 Saga** |

- PostgreSQL 维持 6 库 6 非超级用户物理隔离（`REVOKE ALL ON DATABASE ... FROM PUBLIC`），实测 6 组跨库连接均被拒绝（`permission denied for database`）；`inventory_db`/`order_db` 预留至 `BT3-M3`。
- `compat-api` 与 `compat-migrate` 已从 `deploy/bt3/compose.bt3.yml` 和 `deploy/bt3/nginx/nginx.conf` 彻底移除，`scripts/bt3_stack.py up` 启用 `--remove-orphans` 仅清理 `booktrade-bt3` 项目内的退役容器。

### 2.2 Nginx 1.28 动态网关最终路由（`127.0.0.1:18180`）

| 优先级 / 路径规则 | 上游 | 归属服务与说明 |
|---|---|---|
| `= /metrics`, `= /internal`, `^~ /internal/` | 直接返回 `404` | 严格禁止外部访问监控与服务间内部接口 |
| `= /health/live`, `= /health/ready` | 网关本地 `200` | 隔离单下游故障；各服务独立暴露 `/internal/health/ready` |
| `^~ /api/v1/flash-sales/orders/` | `bt3_order` (`trade-api:8000`) | 精确优先路由（M3 将仅改上游指向 `order-api`） |
| `= /api/v1/orders`, `^~ /api/v1/orders/` | `bt3_order` (`trade-api:8000`) | 订单创建、查询、支付、取消（M3 切 `order-api`） |
| `= /api/v1/listings`, `^~ /api/v1/listings/`, `= /api/v1/flash-sales`, `^~ /api/v1/flash-sales/` | `bt3_inventory` (`trade-api:8000`) | 商品库存与抢购活动（M3 切 `inventory-api`） |
| `^~ /api/v1/auth/` | `bt3_auth` (`auth-api:8000`) | 注册、验证、登录、刷新、注销、改密、`/auth/me`、管理员账户状态 |
| `/api/v1/{books,reviews,tags,favorites,analytics}` | `bt3_catalog` (`catalog-api:8000`) | 书目、书评、标签、收藏、排行榜、UV |
| `location /` | 直接返回 `404` | 无 `compat-api` 兜底回退；全局代理前强制清空 `X-Internal-*` 伪造头 |

### 2.3 服务间稳定内部契约（HMAC + 时间戳验签，仅限 `bt3_internal`）

| 方向 | 内部端点 | 用途 |
|---|---|---|
| `Auth -> Catalog` | `GET /internal/v1/catalog/users/{uid}/contributions` | `/api/v1/auth/me` 聚合用户书目与书评摘要 |
| `Catalog -> Trade` | `POST /internal/v1/catalog-barriers/books/{uid}/delete-check` | 书目删除屏障：`book_catalog_projection` 行锁 + `listings` 存在检查 + `deletion_barrier=true` |
| `Trade -> Catalog` | `GET /internal/v1/catalog/books/{uid}` & `GET /internal/v1/catalog/books` | 新书缺省只读拉取（`DELETING` 返回 404）& 游标分页全量快照重建 |
| `Trade -> Auth` | `GET /internal/v1/auth/users/{uid}/status` & `GET /internal/v1/auth/users` | 卖家投影缺省拉取 & 游标分页全量快照重建（高频交易零 Auth RPC） |

---

## 3. RabbitMQ 与双通道 Outbox/Inbox 故障恢复验证

1. **双通道 Outbox 语义严格隔离**：
   - `channel='LOCAL_CELERY'`（Auth 验证/重置邮件、Catalog 详情缓存延迟双删、Trade 开放抢购取消 `flash.stock.return`）保持原 `PENDING -> DELIVERED -> COMPLETED | FAILED` 状态机与业务完成回执语义。
   - `channel='RABBITMQ'`（`user.upserted.v1`、`book.upserted.v1`、`book.deleted.v1`）启用 `publisher_confirms=True`、`on_return_raises=True` 与 `mandatory=True`：仅在收到 Broker `Basic.Ack` 且未触发 `Basic.Return` 时推进为 `PUBLISHED`（离队消除 120s 误重投），且明确 `PUBLISHED` 仅代表可靠投递至 Broker，不代表下游业务已完成。
2. **已通过实容器故障注入验证的 7 类异常场景**（`tests/bt3/test_m2_t1_messaging.py` 5/5 passed）：
   - **不可路由消息**：发送到无队列绑定路由键时 `mandatory=True` 触发 `Basic.Return` 并抛出投递错误，Outbox 退避重投直至 `FAILED`，绝不误标 `PUBLISHED`；队列绑定修复后经 `replay_failed_outbox_event` 恢复 `PUBLISHED`。
   - **Broker 宕机与发布确认丢失**：实停 `booktrade-bt3-rabbitmq-1` 容器与模拟 `confirm` 超时异常，Outbox 停留在 `PENDING` 退避重试，重启容器后自动重连并完整投递零丢消息。
   - **重复消息与同 ID 异载荷**：同一 `(consumer, message_id)` + 相同 `payload_hash` 在 Inbox 去重幂等跳过且副作用仅执行一次；同 `message_id` 但 `payload_hash` 冲突时拒绝执行并路由至持久化 `*.dlq`。
   - **消费提交前崩溃**：业务处理抛出异常时本地 PG 事务整块回滚（`inbox_messages` 与业务表均无写入），消息进入有限退避重试；重试耗尽后自动进 `*.dlq` 并可经 `replay_dlq_messages` 审计重放恢复。
   - **消费提交后、ACK 前崩溃**：`inbox_messages` 与业务副作用已在同一本地 PG 事务提交，Broker 重投后触发 Inbox 主键冲突去重，业务副作用不重复执行并正常 `basic.ack`。
   - **畸形 JSON/非法信封**：不阻塞队列，直接进 `*.dlq`。
   - **真实 Worker 中继**：`auth-worker` 与 `catalog-worker` 在既有事件循环内自动中继真实注册/改书/删书事件至 `bt3.events`。

---

## 4. 读投影正确性、数据迁移对账与业务回归结果

### 4.1 读投影与并发一致性格栅（`tests/bt3/test_m2_t2_trade_projections.py` + `projections_cli`）
- **单调版本控制**：`book_catalog_projection` 与 `seller_projection` 均以 `source_version` 单调递增条件更新（`WHERE source_version < :incoming_version`），实测乱序迟到 `v1` 事件无法覆盖已落库 `v2`。
- **删除屏障不可逆性**：书目一旦在 `book_catalog_projection` 置 `deletion_barrier=true`（或 `deleted_at IS NOT NULL`），实测即便迟到高版本 `v99` `book.upserted.v1` 事件亦被严格拦截，绝不解除删除屏障或复活已删书目。
- **并发重叠安全重建与对账**：`services/trade/projections_cli.py rebuild` 记录 `rebuild_started_at` 并以 `ON CONFLICT ... WHERE source_version < excluded.source_version` 合入快照、仅清理 `updated_at < rebuild_started_at` 且上游 404 且无关联商品的孤儿行；实测旧快照 `v2` 绝不覆盖重建期间已同步的在线 `v3`，本地损坏/缺行/孤儿经 `reconcile`（exit 1）→ `rebuild` → `reconcile`（exit 0）完整收敛。最终全量套件跑完后实测 live `projections_cli reconcile` 返回 `{"ok": true}`（0 缺失、0 多余、0 不一致）。

### 4.2 三服务只读快照迁移与 Fail-Stop 对账（`scripts/bt3_migrate_snapshot.py`）
- **来源与快照边界**：对源库强制开启 `SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY`（零源库写入），迁移前执行 Fail-Stop 预检：存在任何非终态 `outbox_events (PENDING/DELIVERED)` 或在途 `flash_requests (PROCESSING)` 立即中止并返回非零退出码（已分别构造两类异常验证非零拦截）。
- **零覆盖幂等导入与全维对账**：目标三库分别通过独立非超级用户连接以 `ON CONFLICT DO NOTHING` 导入，实测重复执行全表新增 0 行且不覆盖目标库已有业务修改；对账校验全表行数、`SUM(order_items.total_cents)`、`SUM(order_payments.amount_cents)`、订单状态计数、4 项库存/抢购守恒差值及 `book_catalog_projection`/`seller_projection` 内容 SHA-256 指纹全部为 0 差异。

### 4.3 全量业务回归与原 194 项单体测试复用验证
1. **BT3 完整集成与单元套件（单次连续无中断实跑）**：
   - `conda run -n booktrade python -m pytest -q tests/bt3/` → **`31 passed, 2 warnings in 342.90s`**（零跳过、零失败）：
     - `test_bt_common.py`（4 passed）：非对称 Ed25519/kid/alg 混淆拦截、Redis 安全态 fail-closed、HMAC 内部客户端。
     - `test_m1_t1_gateway_integration.py`（4 passed）：PG 6 组跨库拒绝、网关 404/头净化、内网调用、容器重建动态 DNS 恢复。
     - `test_m1_t2_auth_integration.py`（4 passed）：私钥隔离与探针、认证全生命周期、密码/注销/角色/封禁实时撤销、零 Auth RPC 与 `redis-critical` 断连 fail-closed。
     - `test_m1_t3_catalog_integration.py`（4 passed）：密钥隔离、书目/缓存/热榜/UV/跨服务下单、缓存离线降级、书目删除屏障并发与崩溃恢复。
     - `test_m2_t1_messaging.py`（5 passed）：V2 信封、双通道 Outbox/`mandatory`/重放、事务型 Inbox/崩溃/DLQ 重放、Broker 停机重启恢复、Worker 实时中继。
     - `test_m2_t2_trade_projections.py`（2 passed）：投影同步/乱序/重叠重建/对账/删除屏障防复活、商品搜索筛选排序分页/订单并发与过期/抢购守恒。
     - `test_m2_t3_migration_and_regression.py`（4 passed）：`compat-api` 下线核验、三服务只读迁移 Fail-Stop 与对账、跨服务故障隔离（停 Catalog / 停 Trade）、全业务网关回归（含 12 并发抢 4 库存防超卖）。
     - `test_m2_t3_reused_monolith_suites.py`（4 passed）：系统化复用原 194 项单体后端核心场景——认证/未验证拒绝/429 限流/401 权限矩阵、书目 NUL/空白/ISBN-10/标签幂等与删书缓存一致、商品库存上限 `2147483647`/8 并发同键幂等/6 并发取消/取消与支付互斥/超时支付 409 与 `trade-worker` 自动到期回收、抢购开放期取消经本地 Outbox `flash.stock.return` 回补 Redis 与代次 `1 -> 2` 恢复守恒全 0。
   - **实测发现并修复的真实缺陷**：`services/trade/flash/maintenance.py:differences()` 对 PostgreSQL `SUM(bigint)` 返回的 `Decimal` 未做 `int()` 转换，导致对账差值字典序列化及整型比较异常；已统一 `int(v)` 转换并重建 `booktrade-bt3-trade:local` 镜像复测通过。
2. **既有单体无库回归、前端与发布门禁**：
   - 单体无库及发布门禁测试（`tests/release/` + `src/tests/test_book.py` + `test_flash_demo_gate.py` + `test_load_contracts.py` + `test_worker_supervisor.py` + `test_auth_compatibility.py::test_account_migration_can_generate_offline_sql` + `test_flash_browser_contract.py`）：**`34 passed, 1 skipped`**。
   - 前端：`npm.cmd --prefix frontend run typecheck`、`lint`、`vitest run` → **8 文件 / `38 passed`**。
   - 离线 Alembic SQL 全部 4 条迁移链通过：`alembic.ini`（285 行）、`services/auth/alembic.ini`（61 行）、`services/catalog/alembic.ini`（104 行）、`services/trade/alembic.ini`（188 行）。
   - `ruff check libs services scripts/bt3_stack.py scripts/bt3_migrate_snapshot.py tests/bt3`：零错误；`scripts/validate_release.py`：`passed=true`；`scripts/release_check.py --history`：扫描 2,928 个文件/对象、1,376 历史 Blob、188 提交，0 敏感凭据发现。

---

## 5. 实际资源占用、数据库连接与 `compat-api` 下线核实

全量 31 项回归结束后实时采集（11 个常驻运行容器 + 3 个 `Exited (0)` 迁移容器，**0 个 `compat-api`/`compat-migrate` 容器**）：

| 容器 | 状态 | 实测 RSS | 配置上限 (`mem_limit`) | 占用率 |
|---|---|---:|---:|---:|
| `booktrade-bt3-postgres-1` | Up (healthy) | `86.48 MiB` | `320 MiB` | 27.0% |
| `booktrade-bt3-redis-critical-1` | Up (healthy) | `5.34 MiB` | `192 MiB` | 2.8% |
| `booktrade-bt3-redis-cache-1` | Up (healthy) | `4.23 MiB` | `96 MiB` | 4.4% |
| `booktrade-bt3-rabbitmq-1` | Up (healthy) | `131.10 MiB` | `256 MiB` | 51.2% |
| `booktrade-bt3-gateway-1` | Up (healthy) | `16.96 MiB` | `64 MiB` | 26.5% |
| `booktrade-bt3-auth-api-1` | Up (healthy) | `85.04 MiB` | `160 MiB` | 53.2% |
| `booktrade-bt3-auth-worker-1` | Up (healthy) | `183.30 MiB` | `224 MiB` | 81.8% |
| `booktrade-bt3-catalog-api-1` | Up (healthy) | `77.49 MiB` | `160 MiB` | 48.4% |
| `booktrade-bt3-catalog-worker-1` | Up (healthy) | `71.96 MiB` | `144 MiB` | 50.0% |
| `booktrade-bt3-trade-api-1` | Up (healthy) | `77.92 MiB` | `160 MiB` | 48.7% |
| `booktrade-bt3-trade-worker-1` | Up (healthy) | `71.45 MiB` | `144 MiB` | 49.6% |
| **合计（11 运行容器）** | **11/11 Healthy** | **`811.27 MiB`** | **`1,920 MiB`**（M0 终态 13 容器预算 `2,224 MiB`） | **42.3%** |

- **WSL2 内存与宿主隔离**：WSL2 总内存 `6.6 GiB`，可用 `4.4 GiB`（Swap 仅 `20 KiB`）；8 个 `adaptive-rag-*` 容器保持 `Up 23 hours (healthy)` 零受扰；原 `booktrade-m5-verify_*` 全部 4 个数据卷与 `booktrade-demo-regression` 卷完好无损；Windows `BookTrade-Demo` 保持 `Disabled`，`WSL-Docker-Host` 保持 `Running`。
- **PostgreSQL 连接实测**：`max_connections = 150`；全量回归后稳态应用空闲连接 **`11`**（`auth_db/bt3_auth=3`, `catalog_db/bt3_catalog=2`, `trade_db/bt3_trade=6`，静息初态 `7`），理论配置池上限 `3×8 + 1 + 3 + 3 = 31`（远低于 M0 常态上限 `44` / 峰值上限 `64`）。
- **RabbitMQ 预算验证**：`rabbitmq:3.13-alpine` 实测 RSS `131.10 MiB / 256 MiB`（51.2%），`trade-worker` 单进程异步合并 4 项后台职责实测仅 `71.45 MiB / 144 MiB`（49.6%），有效守住 WSL2 内存预算。

---

## 6. 剩余风险与 BT3-M3 实施入口

1. **`auth-worker` 内存余量观察**：接入 RabbitMQ 异步发布协程后实测 `183.30 MiB / 224 MiB`（81.8%），目前运行稳定但余量相对较紧；M5 压测及长稳演练需重点观测其内存曲线，必要时调整 `mem_limit` 或将其轻量化。
2. **历史 `compat_db` 数据库与 `services/compat/` 过渡包**：`compat-api`/`compat-migrate` 运行时容器已安全下线，`compat_db` 仅保留在隔离 PG 实例中供离线迁移脚本测试；待 M3 完成 `Trade -> Inventory + Order` 拆分后可统一评估是否清理 `services/compat/` 遗留目录。
3. **300 本演示数据集尚未切入 BT3**：按主计划，真实 300 本演示数据迁移与 Chromium 全链路浏览器验收留待 `BT3-M6-T1`，本阶段保持原演示卷只读不动。
4. **BT3-M3 实施入口（需用户明确授权 `BT3-M3` 后启动，本次已停止）**：
   - `BT3-M3-T1`：将 `services/trade` (`trade_db`) 拆分为 `services/inventory` (`inventory_db`) 与 `services/order` (`order_db`)，读投影与删书屏障下沉至 `inventory_db`，新增 `inventory_reservations` 幂等预留账本与 `order_db.saga_operations`（保持 `orders` 原有严格字段约束，不提前放宽）。
   - `BT3-M3-T2`：落地普通下单“先持久化 `saga_operations` → 同步幂等预留 RPC (`POST /internal/v1/reservations`) → 成功落正式订单 `201` / 异常未知返回 `202` 后台收敛”及对应前端 `CheckoutPanel`/`OrderDetailView` 最小兼容。
   - `BT3-M3-T3`：落地支付 Pivot 本地事务（`PENDING_PAYMENT -> PAID` 单步提交 + Outbox `inventory.commit_reservation.v1`）及取消/超时唯一裁决与 `inventory.release_reservation.v1` 返库。
   - `BT3-M3-T4`：落地 Saga 对账恢复、库存四项跨库守恒验算与普通交易网关切换验收。
