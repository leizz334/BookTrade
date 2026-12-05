# BT3-M3 执行与验收报告（Inventory 与 Order 服务拆分、普通下单 Saga 与支付 Pivot 事务）

> 分支：`microservices`（固定 Worktree `D:\Code\fastapi\fastapi-beyond-CRUD`，保留 `main` 于 `47f063fbd25d38f632bd9702ff94d8e5803613dd` 不动，保留所有原有未跟踪文件、M5 演示数据卷与 Adaptive-RAG 服务，未执行 `git push`）。
> 授权范围：`BT3-M3-T1`、`BT3-M3-T2`、`BT3-M3-T3`、`BT3-M3-T4`（未提前进入 `M4–M6`，未执行完整 Locust 性能压测）。

---

## 1. 四项任务验收结果与 Git 提交

| 任务 ID | 状态 | 核心交付物 | 实测验收摘要 |
|---|---|---|---|
| **BT3-M3-T1** | **PASS** (`1803778`) | 拆分独立 `services/inventory/`（`inventory_db` / `bt3_inventory`、Alembic `bt3_inventory_0001` 离线 169 行 DDL、版本化读投影与删书屏障下沉、`inventory_reservations` 预留账本含按 `reservation_id` 事务级 `pg_advisory_xact_lock` 与 `cancel_tombstone`、M3–M4 抢购公开只读+写口 fail-closed 404、`inventory-worker`）与 `services/order/`（`order_db` / `bt3_order`、Alembic `bt3_order_0001` 离线 119 行 DDL、严格保留 `orders` 原有状态与 `expires_at` 约束、独立 `saga_operations` 表、`order-worker`）；`scripts/bt3_migrate_trade_split.py` 只读快照拆分迁移与对账工具 | `tests/bt3/test_m3_t1_split_and_ledger.py` **3/3 passed**：实测 4 组跨库拒绝、`orders` 约束严格拒收 `PROCESSING` 与空 `expires_at`、取消墓碑拦截迟到预留（`409 RESERVATION_CANCELLED`）、6 并发同 ID 仅扣 1 次、10 并发抢 3 库存零超卖、重复核销/重复释放幂等、4 项库存守恒全 0、`trade_db` 拆分迁移 Fail-Stop（拦截未排空 Outbox / 在途抢购 / 活跃抢购）与零覆盖重复迁移 1:1 跨库对账全通 |
| **BT3-M3-T2** | **PASS** (`085643b`) | 普通下单短事务先落库 `saga_operations`（抢占幂等键与确定性 `reservation_id`、释放 DB 锁）→ 无锁同步幂等 `POST /internal/v1/reservations` RPC → 成功建正式 `orders(PENDING_PAYMENT)+order_items` 返 `201` / 明确拒绝标 `FAILED` 透传 `404/403/409` 且零污染 `orders` / 未知结果保 `IN_FLIGHT` 返 `202 PROCESSING` 严禁盲补；`order-worker` 后台 Saga 恢复（`GET /reservations/{rid}` 探测、同 ID 有界重试、放弃前发取消墓碑、超预算标 `BLOCKED`）；前端最小 `202` 兼容（`schema.d.ts`、`lib/orders.ts`、`CheckoutPanel.vue`、`OrderDetailView.vue`、`OrdersView.vue`、`frontend/tests/orders.test.ts`） | `tests/bt3/test_m3_t2_order_saga_and_recovery.py` **2/2 passed (48.02s)**：覆盖同步快速路径 `201/200/409`、8 并发同键幂等、10 并发防超卖（`stock=0`、5 笔成功）、明确拒绝零污染 `orders` 与 `GET /orders/{uid}` 失败终态、预留后 Order 崩溃恢复、实停 `inventory-api` 返 `202` 零盲补及重启自愈、放弃取消墓碑收敛 `CANCELLED:RELEASED`；前端 `typecheck/lint/build` 与 Vitest **8 文件 / 39 passed** |
| **BT3-M3-T3** | **PASS** (`277abc8`) | Order 唯一裁决支付 Pivot 事务（`confirm_payment` 单事务锁单、验有效期与金额、写唯一 `OrderPayment`、置 `PAID` 并写 `inventory.commit_reservation.v1` RABBITMQ Outbox 同步返 `200`，不设 `PAYMENT_PROCESSING`）；买家取消（含未决 `PROCESSING` 订单记录取消意图并发送取消墓碑）；`order-worker` 定时过期裁决（`cancel_next_expired` 写 `inventory.release_reservation.v1` Outbox） | `tests/bt3/test_m3_t3_pivot_payment_cancel_expiry.py` **2/2 passed (57.49s)**：实停 RabbitMQ 期间 Pivot 支付仍同步返 `200 PAID`（含重复 `txn_id` 200 / 异单 `txn_id` 409 / 金额不符 409 / 已付取消 409），重启 RabbitMQ 后自动收敛 `COMPLETED:COMMITTED`；4 笔并发支付与取消严格互斥；6 并发取消仅返库 1 次；过期裁决 409 + 自动返库；在途取消墓碑拦截迟到预留 `409 RESERVATION_CANCELLED`；库存守恒全 0 |
| **BT3-M3-T4** | **PASS** (`97cfe39`) | 跨服务只读 Saga 对账与滞留核销重驱（`services/order/reconciliation.py`、`reconcile_cli.py`、`GET /internal/v1/reconciliation`、`POST /internal/v1/sagas/redrive-settlements`、`order-worker` 周期滞留重驱与 `BLOCKED` 升级）；Nginx 网关四服务正式切换（`bt3_inventory -> inventory-api`、`bt3_order -> order-api`）、Catalog `TRADE_INTERNAL_BASE_URL -> inventory-api`、RabbitMQ 拓扑精简（移除退役 `bt3.trade.projections`）；安全下线 `trade-migrate`/`trade-api`/`trade-worker`；全场景故障与复用回归验收 | `tests/bt3/test_m3_t4_cutover_reconciliation_and_faults.py` **3/3 passed (61.54s)**；全量连续回归 `tests/bt3/` **34 passed, 7 skipped (410.57s)**（跳过仅限已退役 `trade-api` 专属 6 项及 M3 故意关闭的抢购写口 1 项）；live `projections_cli reconcile` 与 `reconcile_cli reconcile` 均 `ok: true`；5 条 Alembic 离线 SQL 链、单体/发布无库单测（34 passed）、前端 39 Vitest、Ruff、`validate_release`、`release_check --history` 全绿 |

---

## 2. 四服务最终架构、数据库归属与数据迁移结果

### 2.1 四服务唯一权威写入所有权（零跨库访问、零无保护双写）

| 服务 | 运行容器 | 权威数据库 / 非超级用户角色 | 独立 Alembic Head | 唯一写入表 | 秘钥、Redis 与 RabbitMQ 角色边界 |
|---|---|---|---|---|---|
| **Auth** | `auth-api`, `auth-worker` | `auth_db` / `bt3_auth` | `bt3_auth_0001`（61 行） | `users`, `outbox_events`, `inbox_messages` | 仅 `auth-api` 挂载 Ed25519 私钥；`redis-critical`（安全态/限流/Celery）+ `rabbitmq`（发布 `user.upserted.v1`） |
| **Catalog** | `catalog-api`, `catalog-worker` | `catalog_db` / `bt3_catalog` | `bt3_catalog_0001`（104 行） | `books`, `tags`, `book_tags`, `reviews`, `book_favorites`, `outbox_events`, `inbox_messages` | 仅只读公钥 + `CATALOG_TELEMETRY_SECRET`；`redis-critical`（验签）+ `redis-cache`（缓存/热榜/UV）+ `rabbitmq`（发布 `book.upserted.v1`, `book.deleted.v1`）；删书屏障指向 `inventory-api` |
| **Inventory** | `inventory-api`, `inventory-worker` | `inventory_db` / `bt3_inventory` | `bt3_inventory_0001`（169 行） | `listings`, `inventory_reservations`, `flash_activities`, `flash_requests`, `book_catalog_projection`, `seller_projection`, `outbox_events`, `inbox_messages` | 仅只读公钥；`redis-critical`（验签安全态，不擅自释放有效预留）；`rabbitmq` 消费 `bt3.inventory.projections` 与 `bt3.inventory.commands`，发布预留核销/释放回执 |
| **Order** | `order-api`, `order-worker` | `order_db` / `bt3_order` | `bt3_order_0001`（119 行） | `orders`, `order_items`, `order_payments`, `saga_operations`, `outbox_events`, `inbox_messages` | 仅只读公钥 + `SIMULATED_PAYMENT_SECRET`；`redis-critical`（验签安全态）；`rabbitmq` 发布 `inventory.commit_reservation.v1` / `inventory.release_reservation.v1` 命令，消费 `bt3.order.replies` |

- **严格物理隔离**：PostgreSQL 通过 `REVOKE ALL ON DATABASE ... FROM PUBLIC` 与独立非超级用户强制隔离，实测跨库连接均被拒绝（`permission denied for database`）。所有跨服务对账均通过签名内部 HTTP 接口与只读快照完成，**零跨库直连 SQL**。
- **`trade-*` 与 `compat-*` 彻底下线**：`deploy/bt3/compose.bt3.yml` 已移除 `trade-migrate`、`trade-api`、`trade-worker`，运行容器列表中零 `trade-*`/`compat-*` 残留；RabbitMQ `vhost=bt3` 仅保留 `bt3.inventory.projections`、`bt3.inventory.commands`、`bt3.order.replies` 及其 3 条 `*.dlq`（均 0 积压，3 条主队列各 1 个活跃消费者）。

### 2.2 Nginx 1.28 动态网关最终路由与 Readiness 语义（`127.0.0.1:18180`）

| 路径规则 | 上游目标 | 路由说明与健康语义 |
|---|---|---|
| `= /metrics`, `= /internal`, `^~ /internal/` | 直接返回 `404` | 禁止外部访问监控指标与服务间内部端点；全局代理前清空 `X-Internal-*` 伪造头 |
| `= /health/live`, `= /health/ready` | 网关本地 `200` | **有意识解耦单下游故障**：实测停止 `order-api` 时网关 `/health/ready`、Catalog `/api/v1/books/`、Inventory `/api/v1/listings/` 仍保持 `200`，仅 `/api/v1/orders/*` 隔离返回 `502/503`；重启 `order-api` 后经 Nginx 动态 DNS 解析自动恢复 `200`。四服务各自在 `/internal/health/ready` 独立校验 DB + `redis-critical` |
| `^~ /api/v1/auth/` | `bt3_auth` (`auth-api:8000`) | 认证、安全撤销、`/auth/me`（聚合 `catalog-api`） |
| `/api/v1/{books,reviews,tags,favorites,analytics}` | `bt3_catalog` (`catalog-api:8000`) | 书目、书评、标签、收藏、排行榜、UV |
| `= /api/v1/listings`, `^~ /api/v1/listings/`, `= /api/v1/flash-sales`, `^~ /api/v1/flash-sales/` | `bt3_inventory` (`inventory-api:8000`) | 商品/库存管理、搜索筛选分页、抢购公开只读与能力探测 |
| `^~ /api/v1/flash-sales/orders/`, `= /api/v1/orders`, `^~ /api/v1/orders/` | `bt3_order` (`order-api:8000`) | 普通下单 Saga、订单查询/取消、模拟支付、历史抢购单收口 |
| `location /` | 直接返回 `404` | 无兜底回退 |

### 2.3 `trade_db` → `inventory_db` + `order_db` 拆分迁移与 M3–M4 抢购兼容契约

1. **拆分迁移机制（`scripts/bt3_migrate_trade_split.py`）**：
   - 对 `trade_db` 强制开启 `SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY` 只读快照，迁移前执行 **Fail-Stop 预检**：若存在任何非终态 `outbox_events (PENDING/DELIVERED)`、在途 `flash_requests (PROCESSING)` 或活跃 `flash_activities (ACTIVE)` 立即非零中止。
   - 目标 `inventory_db` 与 `order_db` 分别通过各自非超级用户以 `ON CONFLICT DO NOTHING` 零覆盖导入，为每笔历史订单按确定性公式 `uuid5(RESERVATION_UUID_NAMESPACE, f"reserve:{order_uid}")` 建立 1:1 `inventory_reservations` 与 `saga_operations` 账本映射（`PENDING_PAYMENT -> RESERVED`、`PAID -> COMMITTED`、`CANCELLED -> RELEASED`）。
   - 切换前实跑 `--via-docker` 结果：`ok: true`、`discrepancy_count: 0`、`open_outbox_events: 0`、`inflight_flash_requests: 0`、`active_flash_activities: 0`；专项测试验证重复迁移 0 新增、0 覆盖且校验 1:1 账本与库存守恒全 0。
2. **M3 ↔ M4 抢购兼容契约**：
   - `GET /api/v1/flash-sales/` 与 `GET /api/v1/flash-sales/{uid}` 在 `inventory-api` 保持公开只读在线；`GET /api/v1/flash-sales/capabilities` 明确返回 `{"test_purchases": false}`。
   - `inventory-api` 所有抢购写/准入端点与 `order-api` `POST /api/v1/flash-sales/orders/{uid}/simulate-payment` 在 M3 阶段保持 **fail-closed (`404`)**，不绕过跨库隔离，待 **BT3-M4** 落地完整跨服务抢购闭环后开放。
   - 迁移前若存在已创建的 `PENDING_PAYMENT` 抢购历史单，均已建立 `inventory_reservations` 映射，可由 Order 唯一裁决支付/取消/过期并异步通知 Inventory 核销或返库。

---

## 3. Saga 状态机、库存预留账本与补偿机制

1. **严格保留 `orders` 原约束 + 独立 `saga_operations`**：
   - `order_db.orders` 完整保留 `status IN ('PENDING_PAYMENT', 'PAID', 'CANCELLED')`、`expires_at NOT NULL AND expires_at > created_at` 及 `order_items` 完整快照字段（实测 PostgreSQL 直接拒绝写入 `PROCESSING` 或空 `expires_at`）。
   - 未决下单请求、明确失败终态、在途取消意图、重试预算与异步核销态统一由 `order_db.saga_operations` 承载：
     - `status`: `IN_FLIGHT | ORDER_CREATED | COMPLETED | FAILED | CANCELLED | BLOCKED`
     - `step`: `RESERVING | CREATING_ORDER | COMMITTING | RELEASING | DONE`
     - `settlement_state`: `NONE | PENDING_COMMIT | COMMITTED | PENDING_RELEASE | RELEASED`
2. **普通下单 Persist-First Saga（零跨网络长事务/行锁）**：
   - **TX1（极短本地事务）**：以 `(buyer_uid, idempotency_key)` 抢占插入 `saga_operations`（生成确定性 `order_uid` 与 `reservation_id`）后**立即提交并释放所有 DB 锁**；同键并发命中 `ON CONFLICT` 时先校 `request_hash`（不同返 `409`），再按已落库状态返回 `200`/`202`/原始业务拒绝错误。
   - **跨服务无锁 RPC**：调用 `inventory-api` `POST /internal/v1/reservations`（`reservation_id` 幂等键，Inventory 侧使用 `pg_advisory_xact_lock(hashtextextended(:rid, 0))` 串行化同 `reservation_id` 的预留/核销/释放/取消墓碑）。
   - **明确结果 vs 未知结果**：
     - 预留成功 → **TX2** 同事务创建正式 `orders(PENDING_PAYMENT) + order_items` 并推进 `saga_operations -> ORDER_CREATED`，返 `201`。
     - 明确业务拒绝（`404`/`403`/`409`）→ 标 `saga_operations -> FAILED` 并记录 `failure_code/http_status`，**绝不写入 `orders`**，原样透传错误码；重放同幂等键返回一致错误，查询 `GET /api/v1/orders/{uid}` 返回结构化 `FAILED` 终态。
     - 超时 / 5xx / 网络未知 → 保持 `IN_FLIGHT`，返回 `202 Accepted`（`status: "PROCESSING"`），**严禁盲目补偿**；由 `order-worker` 周期调用 `GET /internal/v1/reservations/{rid}` 探测实际账本状态，若已 `RESERVED` 则补齐正式订单，若未预留则按有界重试窗口同 `reservation_id` 重试，超窗放弃前发送 `ReleaseReservation` 取消墓碑阻止迟到预留，耗尽预算升级 `BLOCKED` 触发告警。
3. **取消墓碑（Cancel Tombstone）**：
   - 当买家取消尚在 `PROCESSING` 的订单，或 `order-worker` 放弃超时未决 Saga 时，`ReleaseReservation` 即便**早于**迟到的 `POST /internal/v1/reservations` 到达 Inventory，Inventory 也会在 `inventory_reservations` 插入 `status='RELEASED', cancel_tombstone=true` 墓碑行；随后迟到的预留请求被严格拦截并返回 `409 RESERVATION_CANCELLED`，彻底杜绝库存悬挂。
4. **Order 唯一裁决的支付 Pivot 事务、取消与超时回收**：
   - 支付（`confirm_payment`）、买家取消（`cancel_order`）、定时过期（`cancel_next_expired`）均在 `order_db` 对 `orders` 行加 `SELECT ... FOR UPDATE` 互斥裁决，**Inventory 绝不因过期擅自释放有效预留**。
   - **Pivot Transaction**：支付成功在单本地事务内一次性完成校验、`OrderPayment` 唯一插入、`orders.status='PAID'`、`saga_operations.settlement_state='PENDING_COMMIT'` 与 `inventory.commit_reservation.v1` Outbox 落库，同步返回 `200` 支付回执（**无 `PAYMENT_PROCESSING` 中间态**），即便此时 RabbitMQ 宕机亦不阻塞支付提交。
   - **异步核销与滞留重驱**：`order-worker` 经 RabbitMQ 发送 `CommitReservation` / `ReleaseReservation` → `inventory-worker` 同事务 Inbox 幂等核销/返库并回发 `inventory.reservation_committed.v1` / `inventory.reservation_released.v1` → `order-worker` 收口 `COMPLETED:COMMITTED` / `CANCELLED:RELEASED`；对超时未收口的 `PENDING_COMMIT`/`PENDING_RELEASE`，`order-worker` 与 `services/order/reconcile_cli.py redrive` 按探测结果自愈或重驱 Outbox，超重试上限自动升级 `BLOCKED`。

---

## 4. 正常、并发及故障场景测试结果

1. **BT3 全量连续回归套件（实测 4 服务实时网关）**：
   - `conda run -n booktrade python -m pytest -v tests/bt3/` → **`34 passed, 7 skipped in 410.57s`**（0 失败）：
     - `test_bt_common.py`：**4 passed**（非对称 JWT/kid/alg 混淆、Redis fail-closed、HMAC 内部客户端、FastAPI 依赖）。
     - `test_m1_t1_gateway_integration.py`：**4 passed**（跨库拒绝、`/internal` & `/metrics` 404 + 头净化、内网调用、容器重建动态 DNS 恢复）。
     - `test_m1_t2_auth_integration.py`：**4 passed**（私钥隔离、Ed25519 生命周期与 `/auth/me` 聚合、改密/注销/角色变更/封禁实时撤销、零 Auth RPC 与 `redis-critical` fail-closed 503）。
     - `test_m1_t3_catalog_integration.py`：**4 passed**（密钥隔离、书目/缓存/热榜/UV/跨服务下单、缓存降级、书目删除屏障 10 轮并发与崩溃恢复）。
     - `test_m2_t1_messaging.py`：**5 passed**（V2 信封、双通道 Outbox/`mandatory` 不可路由与重放、事务型 Inbox/崩溃/DLQ 重放、真实 RabbitMQ 停机重启恢复、Worker 实时中继）。
     - `test_m2_t3_reused_monolith_suites.py`：**3 passed, 1 skipped**（复用原 194 项单体核心场景：Auth 未验证/429 限流/401 矩阵、Catalog ISBN/标签/书评/缓存一致、商品库存上限/8 并发同键幂等/6 并发取消异步单次返库/支付与取消严格互斥/到期 409 与 `order-worker` 自动回收；仅抢购写口因 M3 门禁 `test_purchases=false` 预期跳过）。
     - `test_m3_t1_split_and_ledger.py`：**3 passed**（隔离库与严格 `orders` 约束、预留账本并发/幂等/墓碑/异步核销、`trade_db` 拆分迁移 Fail-Stop 与 1:1 对账）。
     - `test_m3_t2_order_saga_and_recovery.py`：**2 passed**（同步快速路径/明确拒绝零污染、未知 `202` 实停 `inventory-api` 零盲补自愈、预留后 Order 崩溃恢复、取消墓碑放弃）。
     - `test_m3_t3_pivot_payment_cancel_expiry.py`：**2 passed**（实停 RabbitMQ Pivot 支付同步 200 与恢复核销、4 笔并发支付与取消互斥、6 并发取消、自动过期与在途取消墓碑）。
     - `test_m3_t4_cutover_reconciliation_and_faults.py`：**3 passed (61.54s)**（4 服务网关路由/`trade-*` 下线/抢购读写门禁/网关 readiness 语义、全链路 16 并发抢 6 库存零超卖+4 笔支付+2 笔取消+商品搜索与删除屏障、Outbox 失败 `redrive` 自愈/`BLOCKED` 升级告警/悬挂预留实测检出与恢复）。
     - *跳过说明*：`test_m2_t2_trade_projections.py`（2 项）与 `test_m2_t3_migration_and_regression.py`（4 项）针对已退役的 M2 `trade-api`/`trade-worker`，已被上述 10 项 4 服务 M3 专项测试完整替代；`test_reused_flash_sale_outbox_return_and_generation_recovery`（1 项）因 M3 抢购写口 fail-closed 预期跳过，将于 M4 恢复运行。
2. **其他工程与回归验证**：
   - **全部 5 条 Alembic 离线 SQL 链通过**：`alembic.ini`（285 行）、`services/auth/alembic.ini`（61 行）、`services/catalog/alembic.ini`（104 行）、`services/inventory/alembic.ini`（169 行）、`services/order/alembic.ini`（119 行）。
   - **单体无库及发布门禁单测**：**`34 passed, 1 skipped`**（`0.92s`）。
   - **前端全门禁**：`npm.cmd run typecheck`、`npm.cmd run lint`、`npx.cmd vitest run`（**8 文件 / 39 passed**）、`npm.cmd run build`（7.48s）全绿。
   - **代码与安全检查**：`ruff check` 零错误；`scripts/validate_release.py` `passed: true`；`scripts/release_check.py --history` 0 凭据泄漏。

---

## 5. 库存守恒、防重复扣减/返库与悬挂预留对账结果

1. **全量实测后的线上双对账结果**：
   - **读投影对账（`services.inventory.projections_cli rebuild` + `reconcile`）**：`{"ok": true, "books": {"expected_count": 0, "actual_active_count": 0, "missing_count": 0, "extra_active_count": 0, "mismatched_count": 0}, "sellers": {"expected_count": 7, "actual_count": 7, "missing_count": 0, "extra_count": 0, "mismatched_count": 0}}`。
   - **跨服务 Order ↔ Inventory 对账（`services.order.reconcile_cli reconcile`）**：
     ```json
     {
       "ok": true,
       "inventory": {
         "ok": true,
         "flash_balance_violations": 0,
         "listing_flash_stock_diffs": 0,
         "listing_reserved_stock_diffs": 0,
         "flash_reserved_diffs": 0,
         "negative_stock_rows": 0,
         "stale_reserved_count": 0
       },
       "order": {
         "audited_orders": 0,
         "missing_items": 0,
         "paid_payment_mismatches": 0,
         "non_paid_with_payment": 0,
         "inflight_sagas": 0,
         "pending_settlements": 0,
         "blocked_sagas": 0
       },
       "dangling_reservations_count": 0,
       "discrepancy_count": 0
     }
     ```
2. **关键不变量专项证明**：
   - **防超卖与守恒**：10 并发抢 3 库存（T1）、10 并发抢 5 库存（T2）、16 并发抢 6 库存（T4）均零超卖；所有场景核销/取消后 `listing_reserved_stock_diffs == 0`、`negative_stock_rows == 0`、`flash_balance_violations == 0`。
   - **防重复扣减与重复返库**：6 并发同 `reservation_id` 预留（T1）、8 并发同 `Idempotency-Key` 下单（T2/Reused）均仅扣减 1 次库存；重复 `commit_reservation` 与 6 并发取消重复 `release_reservation`（T1/T3/Reused）均严格幂等仅返库 1 次。
   - **悬挂预留与 `BLOCKED` 检出**：T4 故障测试人为构造 1 条无对应 Order 的 `RESERVED` 预留行与 1 条耗尽重试的 `BLOCKED` Saga，`reconcile_cli reconcile` 均以非零退出码精准检出 `dangling_reservations_count >= 1` 与 `blocked_sagas >= 1`；清理后恢复 `exit 0`、`ok: true`。

---

## 6. 前端兼容、实际资源占用与 BT3-M4 实施入口

### 6.1 前端最小兼容（正常体验零退化）
- 正常快速路径（`201`）与原下单/支付/取消交互完全一致；仅在出现跨服务未知结果返回 `202 PROCESSING` 时，前端保留同一 `Idempotency-Key` 避免误生重复订单，跳转至订单详情页以有界指数退避（1s → 2s → 4s → 6s，上限 12 次）轮询 `GET /api/v1/orders/{uid}`，待收敛至 `PENDING_PAYMENT` / `FAILED` / `CANCELLED` 后自动释放幂等键，并支持在 `PROCESSING` 态触发取消。
- 新增 `frontend/tests/orders.test.ts` 3 项测试覆盖 `201`、`202` 轮询收敛与 `FAILED` 展示，前端 Vitest 由 38 项增至 **39 passed**。

### 6.2 终态四服务实测资源占用（vs M0-T2 预算）

全量 34 项 BT3 回归后实时采集（**13 个常驻运行容器** + 4 个 `Exited (0)` 迁移容器，**0 个 `trade-*`/`compat-*` 容器**）：

| 容器 | 状态 | 实测 RSS | 配置上限 (`mem_limit`) | 占用率 |
|---|---|---:|---:|---:|
| `booktrade-bt3-postgres-1` | Up (healthy) | `110.20 MiB` | `320 MiB` | 34.4% |
| `booktrade-bt3-redis-critical-1` | Up (healthy) | `5.81 MiB` | `192 MiB` | 3.0% |
| `booktrade-bt3-redis-cache-1` | Up (healthy) | `3.94 MiB` | `96 MiB` | 4.1% |
| `booktrade-bt3-rabbitmq-1` | Up (healthy) | `131.30 MiB` | `256 MiB` | 51.3% |
| `booktrade-bt3-gateway-1` | Up (healthy) | `17.02 MiB` | `64 MiB` | 26.6% |
| `booktrade-bt3-auth-api-1` | Up (healthy) | `85.02 MiB` | `160 MiB` | 53.1% |
| `booktrade-bt3-auth-worker-1` | Up (healthy) | `181.90 MiB` | `224 MiB` | 81.2% |
| `booktrade-bt3-catalog-api-1` | Up (healthy) | `77.76 MiB` | `160 MiB` | 48.6% |
| `booktrade-bt3-catalog-worker-1` | Up (healthy) | `70.74 MiB` | `144 MiB` | 49.1% |
| `booktrade-bt3-inventory-api-1` | Up (healthy) | `76.37 MiB` | `160 MiB` | 47.7% |
| `booktrade-bt3-inventory-worker-1` | Up (healthy) | `67.47 MiB` | `144 MiB` | 46.9% |
| `booktrade-bt3-order-api-1` | Up (healthy) | `75.32 MiB` | `160 MiB` | 47.1% |
| `booktrade-bt3-order-worker-1` | Up (healthy) | `64.78 MiB` | `144 MiB` | 45.0% |
| **合计（13 运行容器）** | **13/13 Healthy** | **`967.63 MiB`** | **`2,224 MiB`**（100% 符合 M0 预算） | **43.5%** |

- **PostgreSQL 连接数**：全量回归后 4 个业务库应用连接合计 **18 个**（`auth_db`: 3、`catalog_db`: 4、`inventory_db`: 6、`order_db`: 5），处于 44 配置连接池上限及 `max_connections=150`（12.0%）安全水位内。
- **宿主机与安全隔离**：WSL2 内存 `6.6 GiB` 总量 / `2.4 GiB` 已用 / **`4.2 GiB` 可用**（Swap 仅 5.0 MiB）；8 个 `adaptive-rag-*` 容器全部健康零受扰；原 `booktrade-m5-verify_*` 等历史卷完好；Windows 计划任务 `BookTrade-Demo` 保持 `Disabled`、`WSL-Docker-Host` 保持 `Running`。

### 6.3 剩余关注点与 BT3-M4 实施入口
- **已知受控事项**：
  1. 抢购写/准入端点与 `POST /api/v1/flash-sales/orders/{uid}/simulate-payment` 按 M3 契约故意保持 fail-closed (`404`)，待 **BT3-M4** 实现跨服务抢购闭环后开放，并同步恢复 `test_reused_flash_sale_outbox_return_and_generation_recovery`。
  2. `auth-worker`（Celery threads pool）当前 RSS `181.90 MiB / 224 MiB`（81.2%），在 M4–M5 压测前需继续观测内存水位，必要时在 M5 可观测与调优阶段优化导入依赖或并发度。
  3. 仅在部分既有 M1/M2 测试直接执行 `DELETE FROM auth_db.users/catalog_db.books` 清理测试数据时，会产生未走删除事件的孤儿投影行，可通过 `services.inventory.projections_cli rebuild` 一键消除（生产删书均走删除屏障事件链，不受影响）。
- **BT3-M4 实施入口（待明确授权后启动）**：
  - **`BT3-M4-T1`**：Inventory 侧重构抢购高并发准入（本地验证 JWT + Redis 安全态零 Auth RPC、Redis Lua + Stream、`generation` 栅栏、创建活动预留 `inventory_reservations` / 写入 `flash.order_create.v1` Outbox）。
  - **`BT3-M4-T2`**：Order 侧消费 `flash.order_create.v1` 幂等落单与回执、抢购支付/取消/超时返库跨服务闭环（恢复 `/api/v1/flash-sales/orders/{uid}/simulate-payment`）、开放 `test_purchases` 与代次重建对账。
  - **`BT3-M4-T3`**：跨服务抢购并发、故障恢复（断 Redis/RabbitMQ/Order/Inventory、代次漂移、取消返库）与库存守恒全验收。
