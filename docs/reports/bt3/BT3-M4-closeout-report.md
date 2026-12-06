# BT3-M4 执行与验收报告（跨服务高并发抢购：Redis Lua + Stream、RabbitMQ 异步落单与恢复验收）

> 分支：`microservices`（固定 Worktree `D:\Code\fastapi\fastapi-beyond-CRUD`，保留 `main` 于 `47f063fbd25d38f632bd9702ff94d8e5803613dd` 不动，保留所有原有未跟踪文件、M5 演示数据卷与 Adaptive-RAG 服务，未执行 `git push`）。
> 授权范围：`BT3-M4-T1`、`BT3-M4-T2`、`BT3-M4-T3`（未提前进入 `M5–M6`，本阶段以并发与故障正确性为主，未执行正式 Locust 性能对照矩阵，不将 10,000 次请求表述为 10,000 QPS）。

---

## 1. 三项任务验收结果与 Git 提交

| 任务 ID | 状态 | 核心交付物 | 实测验收摘要 |
|---|---|---|---|
| **BT3-M4-T1** | **PASS** (`e22e361`) | 扩展 `libs/bt_common/messaging.py`（新增 `flash.stock_reserved.v1` / `flash.order_created.v1` / `flash.order_rejected.v1` 路由键与 `bt3.order.flash_orders` / `bt3.inventory.flash_replies` 持久化队列及 DLQ）；实现 `services/inventory/flash/*`（7 个 Lua 脚本：`warm`/`admit`/`repair`/`ack_processing`/`finish`/`sync_terminal`/`return_stock`，连接池化 Redis 客户端，短 PG 校验释放连接后再调 Redis Lua，显式拆分 `PREPARING (503)` 与 `PROCESSING (202)`，全程零 Auth HTTP RPC，`StreamConsumer` 同事务提交 `FlashRequest(PROCESSING)` + `InventoryReservation(RESERVED)` + `flash.stock_reserved.v1` Outbox 后 `XACK`）；接入 `inventory-worker` Stream 与 `LOCAL_CELERY flash.stock.return` 循环；默认门禁严格关闭（`FLASH_SALE_TEST_MODE=false`） | `tests/bt3/test_m4_t1_flash_admission.py` **2/2 passed (85.91s)**：默认 404 门禁与 `isolated_mode()` 守卫、禁用单库 `PG_TEST`/`/purchase/pg` (404)、实停 `auth-api` 期间完成 12 并发同键幂等/自购/旧代次/限购/售罄/结果查询验证 **0 Auth RPC**、`StreamConsumer` 提交前崩溃完整回滚、提交后 `XACK` 前崩溃幂等回收、重复消息幂等、`PREPARING (503)` 经 `repair.lua` 恢复、`PROCESSING` 重放返 `202`（不误返 `503`）、`price_changed` 局部退还与 4 项本地库存守恒全 0 |
| **BT3-M4-T2** | **PASS** (`07374b3`) | `services/order/service.py` 新增 `handle_flash_stock_reserved` 事务型 Inbox（`bt3.order.flash_orders`，按 `(activity_uid, buyer_uid)` 事务级 advisory lock 串行化一人一单，单事务同落 `inbox_messages` + 严格约束 `orders(PENDING_PAYMENT)/order_items/saga_operations(FLASH_ORDER)` + `flash.order_created.v1` 或 `flash.order_rejected.v1` Outbox 提交后再 ACK）；`order-api` 隔离 `_flash_isolated_mode()` 模拟支付口 `/api/v1/flash-sales/orders/{uid}/simulate-payment` 与内部活动计数口 `/internal/v1/flash-activities/{uid}/counts`；`services/inventory/flash/replies.py` 消费 `bt3.inventory.flash_replies` 同事务关联 `order_uid -> SUCCEEDED` 或按活动状态释放预留并写 `LOCAL_CELERY flash.stock.return` 回补 Redis，提交后同步 Redis 终态；前端 `schema.d.ts`、`discovery.ts`、`FlashResultPanel.vue`、`flashDisplay.test.ts` 兼容对齐 | `tests/bt3/test_m4_t2_flash_order_loop.py` **2/2 passed (59.63s)**：覆盖默认 404 模拟支付、端到端跨服务异步落单与关联、抢购支付 Pivot + 幂等重放 + Inventory 核销 `COMMITTED`、开放活动买家取消与自动过期经 `ReleaseReservation` 返 `available` + `LOCAL_CELERY` 回补 Redis（原买家仍受限购、新买家成功抢占）、Order `buyer_limit` 拒绝补偿返库+Redis 回补、6 项跨服务对账全 0，以及 Order 与 Inventory 双侧 Inbox 提交前崩溃回滚与提交后 ACK 前崩溃去重；前端 `typecheck/lint/build` 与 Vitest **8 文件 / 39 passed** |
| **BT3-M4-T3** | **PASS** (`17d90d4`) | 增强 `services/inventory/flash/maintenance.py` 跨服务可重入关闭（`CLOSING -> CLOSED` 围栏 Redis、终止未入库请求、等待并经 Order 内部摘要自愈在途 `PROCESSING`，未收敛拒关返 `503` 绝不丢单）与代次恢复（`PAUSED -> gen+1 -> ACTIVE`）；增强 `reconcile_inventory` 输出 `processing_flash_requests`；恢复 M3 跳过的单体复用抢购测试 `test_reused_flash_sale_outbox_return_and_generation_recovery` 全链路运行；新增 `tests/bt3/test_m4_t3_flash_recovery_and_10k_acceptance.py` 完成 100 配额 / 10,000 次有效请求跨服务并发验收及多组件故障恢复矩阵 | `test_m4_t3` + 恢复的复用抢购测试 **3/3 passed (226.34s)**；完整连续无中断 `tests/bt3/` 回归 **41 passed, 6 skipped (770.21s)**（仅跳过已退役 M2 `trade-api` 专属 6 项，M3 跳过的抢购回归已 100% 恢复通过）；5 条 Alembic 离线 SQL 链、单体/发布无库单测（34 passed）、前端 39 Vitest、Ruff、`validate_release`、`release_check --history` 全绿 |

---

## 2. 完整跨服务抢购链路与状态边界

### 2.1 端到端数据流（零跨库访问、零 Auth HTTP RPC）
```text
Buyer (Ed25519 JWT)
  ─▶ Nginx Gateway (:18180) ─▶ inventory-api (本地公钥验签 + redis-critical 单次 MGET，0 Auth RPC)
  ─▶ 短 PG 读取活动/已落库结果并立即归还连接池
  ─▶ redis-critical Lua admit.lua (原子 stock-1、b:{buyer}、r:{id}=PREPARING -> XADD -> QUEUED)
  ─▶ HTTP 202 QUEUED（明确非落单；若 XADD 异常停留在 PREPARING 返 HTTP 503 由 repair.lua 恢复）
  ─▶ inventory-worker StreamConsumer:
       单 inventory_db 事务提交:
         1) FlashRequest(PROCESSING, order_uid=NULL)
         2) flash_activities.available -= 1, reserved += 1
         3) inventory_reservations(RESERVED, reservation_id=uuid5("reserve:"+order_uid))
         4) outbox_events(RABBITMQ, flash.stock_reserved.v1)
       提交成功后执行 ack_processing.lua (Redis r:{id} -> PROCESSING + XACK)
  ─▶ RabbitMQ (bt3.events -> bt3.order.flash_orders)
  ─▶ order-worker TransactionalInboxConsumer (order.flash_orders):
       单 order_db 事务提交:
         1) inbox_messages 去重 + pg_advisory_xact_lock(activity_uid, buyer_uid)
         2) 校验 (flash_activity_uid, buyer_uid) 唯一性
         3a) 通过 -> 建正式 Order(PENDING_PAYMENT, expires_at=now+15m) + OrderItem + SagaOperation(FLASH_ORDER) + flash.order_created.v1 Outbox
         3b) 冲突 -> 写 flash.order_rejected.v1(buyer_limit) Outbox
       提交成功后执行 RabbitMQ basic.ack
  ─▶ RabbitMQ (bt3.events -> bt3.inventory.flash_replies)
  ─▶ inventory-worker TransactionalInboxConsumer (inventory.flash_replies):
       单 inventory_db 事务提交:
         - flash.order_created.v1 -> FlashRequest(SUCCEEDED, order_uid=order_uid)，提交后同步 Redis sync_terminal.lua
         - flash.order_rejected.v1 -> FlashRequest(FAILED, reason) + 释放 InventoryReservation(RELEASED) + 开放期写 LOCAL_CELERY flash.stock.return 回补 Redis / 关闭期回普通库存 listings.stock
       提交成功后执行 RabbitMQ basic.ack
```

### 2.2 四层状态边界与 HTTP 状态码矩阵

| 层级 / 状态 | 存储权威 | `POST /purchase` 状态码 | `GET /requests/{id}` 状态 | 语义与补偿规则 |
|---|---|---:|---|---|
| **Redis 准入准备态 `PREPARING`** | `redis-critical` 账本 | `503` | `200 (PREPARING)` | `XADD` 异常瞬态；由 `repair.lua` 补推入队，严禁直接返库或换键盲买 |
| **Redis 准入入队态 `QUEUED`** | `redis-critical` 账本 + Stream | `202` | `200 (QUEUED)` | 已预扣 Redis 配额并进入 Stream，**不等于已落单** |
| **PG 持久化预留态 `PROCESSING`** | `inventory_db` (`flash_requests` + `inventory_reservations`) | **`202`**（严禁误返 `503`） | `200 (PROCESSING)` | Inventory 已持久锁库并投递 `flash.stock_reserved.v1`，等待 Order 确认；结果未知不得盲补 |
| **跨服务终态 `SUCCEEDED`** | `order_db.orders` + `inventory_db.flash_requests(order_uid)` | `200`（含 `order_uid`） | `200 (SUCCEEDED)` | 正式抢购单已落库；支付、取消与超时完全复用 M3 Order 唯一裁决与支付 Pivot |
| **明确失败终态 `FAILED`** | Redis 立即拒收或 `inventory_db.flash_requests(failure_code)` | `409`（含 `failure_code`） | `200 (FAILED)` | 预留前本地拒绝经 `finish.lua` 退 Redis 与买家位；预留后 Order 拒绝按持久化预留幂等释放并经 `LOCAL_CELERY` 幂等回补 Redis |
| **未知态 `UNKNOWN`** | 无 PG 持久记录且代次不匹配或 Redis 丢失 | `503` | `200 (UNKNOWN)` | 禁止凭空创单或误返库存，引导保留原操作核实 |

---

## 3. 万次有效请求并发验收结果（正确性口径）

复用原单体万次抢购验收场景（[test_m4_t3_flash_recovery_and_10k_acceptance.py](file:///d:/Code/fastapi/fastapi-beyond-CRUD/tests/bt3/test_m4_t3_flash_recovery_and_10k_acceptance.py)），在真实 4 服务 + PG + Redis + RabbitMQ 环境下执行：

- **测试条件**：活动配额 `quota = 100`、同一商品额外普通库存 `12`（总初始 `stock = 112`）；生成 **10,000 名不同合格买家**的真实 Auth Ed25519 Access Token；**抢购准入突发期间全程停止 `auth-api` 容器**。
- **统计结果（明确区分入口受理与真实落单，不表述为 10,000 QPS）**：
  - **Auth 服务 HTTP RPC 次数**：**`0`**（`auth-api` 全程处于停止态，10,000 次鉴权全部由 `inventory-api` 本地公钥验签 + `redis-critical` 单次 `MGET` 完成）。
  - **入口受理（HTTP 阶段，32 并发耗时 `63.11s`）**：
    - 抢购受理成功（`202 QUEUED`）：**`100`**
    - 入口明确失败终态（`409 FAILED: sold_out`）：**`9,900`**
    - 锚点同键并发重放（`202 QUEUED`，同一 `request_id`）：**`100 / 100`**
    - 锚点异键限购拦截（`409 FAILED: buyer_limit`）：**`100 / 100`**
    - 并发普通订单（与抢购同商品竞争 12 件普通库存）：**`12 × 201 Created`**、**`3 × 409 InsufficientStock`**
    - 异常 / 5xx / 未决丢失请求：**`0`**
  - **异步落单前断言（证明 `202 ≠ 订单`）**：Stream `XLEN = 100`、Redis `stock = 0`、`order_db` 抢购订单数 = **`0`**；随后额外注入 **100 条重复 Stream 消息**（`XLEN = 200`）。
  - **异步收敛结果（启动 `inventory-worker` 后全链路排空耗时 `1.31s`）**：
    - `order_db` 真实创建抢购订单：**`100` 笔**（**`100` 名唯一买家、`100` 件总数量**）
    - `inventory_db.flash_requests`：`SUCCEEDED = 100`、`PROCESSING = 0`、`FAILED = 0`
    - Redis Stream `XPENDING`：**`0`**
    - 超卖、重复订单、重复扣减、重复返库、对账差异：全部 **`0`**
  - **关闭与关后结算核验**：活动顺利关闭为 `CLOSED`（`available=0, reserved=100, sold=0, returned=0`）；关后实测 2 笔抢购单支付 Pivot（`PAID -> COMMITTED`, `sold=2, flash_stock=98`）与 2 笔抢购单取消（`CANCELLED -> RELEASED`，直接回拨普通库存 `listings.stock: 0 -> 2`, `returned=2, flash_stock=96`），最终 6 项跨服务对账差异全为 **`0`**。

---

## 4. 故障恢复矩阵与回归验证结果

### 4.1 已实测通过的跨服务故障恢复场景
1. **双消费者提交前后与 ACK 前后崩溃**：
   - Inventory `StreamConsumer`：提交前崩溃（PG 0 写入 + `XPENDING=1`）→ 重试成功；提交后 `XACK` 前崩溃（PG 已落 `PROCESSING + RESERVED + Outbox`，`XPENDING=1`）→ `XAUTOCLAIM` 幂等回收不重复扣库与不重复写 Outbox；重复 Stream 消息幂等 `XACK`。
   - Order `order.flash_orders` Inbox：提交前崩溃全回滚重试；提交后 `ACK` 前崩溃经 `order_db.inbox_messages` 主键去重零重复建单（仅 1 条回复 Outbox）。
   - Inventory `inventory.flash_replies` Inbox：提交前崩溃保持 `PROCESSING` 重试；提交后 `ACK` 前崩溃经 `inventory_db.inbox_messages` 去重收敛 `SUCCEEDED`。
2. **`PREPARING (503)` 修复**：注入 `XADD` 异常使记录停留在 `PREPARING`，重放返 `503`，`repair.lua` 补推入队并完整收敛。
3. **Order 拒绝补偿**：构造同买家重复 `flash.stock_reserved.v1` 触发 Order `buyer_limit` 拒绝 → `flash.order_rejected.v1` → Inventory 释放 `InventoryReservation(RELEASED)` 并经 `LOCAL_CELERY flash.stock.return` 幂等回补 Redis。
4. **Redis 丢失与代次 `1 -> 2 -> 3` 重建**：删 ledger 触发自动 `PAUSED` 与 `503 UNKNOWN` → 非卖家 `recover` 403 → 卖家幂等 `recover` 升代次并保留历史 `SUCCEEDED` 与 `buyer_limit`；全删 ledger + stream 后升代次 3，丢失请求返回 `UNKNOWN` 不伪造订单，迟到旧代次 Stream 拒收 `stale_generation`，旧代次 `flash.stock.return` 被忽略不污染新代次库存。
5. **在途 `PROCESSING` 期间停 `order-worker` 与重启 RabbitMQ + 可重入关闭**：在途期间 `POST /close` 围栏进入 `CLOSING` 并返回 `503` 拒绝丢弃未确认订单；经历 RabbitMQ 真实停启与 `order-worker` 恢复后在途订单自动收敛 `SUCCEEDED`，再次调用 `POST /close` 顺利结算 `CLOSED` 并将剩余可用配额回拨普通库存。

### 4.2 全量回归与门禁统计
- **BT3 全量连续无中断回归（live 4 服务）**：`conda run -n booktrade python -m pytest -v tests/bt3/` → **`41 passed, 6 skipped in 770.21s`**（0 失败；M3 跳过的 `test_reused_flash_sale_outbox_return_and_generation_recovery` 已恢复并在 4 服务实网通过；6 项跳过仅限已退役的 M2 `trade-api` 专属用例，已被 16 项 4 服务 M3/M4 测试替代）。
- **全部 5 条 Alembic 离线 SQL 链**：`alembic.ini` (285) / `auth` (61) / `catalog` (104) / `inventory` (169) / `order` (119) 全通。
- **单体无库及发布门禁单测**：**`34 passed, 1 skipped`**（`1.17s`）。
- **前端全门禁**：`typecheck`、`lint`、`vitest run`（**8 文件 / 39 passed**）、`vite build`（`8.13s`）全绿。
- **代码与安全扫描**：`ruff check` 零错误；`scripts/validate_release.py` `passed: true`；`scripts/release_check.py --history` 0 敏感凭据泄漏。

---

## 5. 库存对账、API 与前端兼容及开放策略

1. **全量实测后的线上双对账**：
   - `services.inventory.projections_cli rebuild` + `reconcile`：`{"ok": true}`（books `0/0`、sellers `7/7`，0 缺失、0 多余、0 不一致）。
   - `services.order.reconcile_cli reconcile`：`{"ok": true}`（`flash_balance_violations=0`、`listing_flash_stock_diffs=0`、`listing_reserved_stock_diffs=0`、`flash_reserved_diffs=0`、`negative_stock_rows=0`、`processing_flash_requests=0`、`stale_reserved_count=0`、`paid_payment_mismatches=0`、`inflight_sagas=0`、`pending_settlements=0`、`blocked_sagas=0`、`dangling_reservations_count=0`、`discrepancy_count=0`）。
   - RabbitMQ `vhost=bt3` 全部 5 条业务队列（`bt3.inventory.projections`、`bt3.inventory.commands`、`bt3.inventory.flash_replies`、`bt3.order.replies`、`bt3.order.flash_orders`）各 1 个活跃消费者且积压为 `0`，全部 5 条 `*.dlq` 队列为 `0`。
2. **API、前端兼容与开放策略**：
   - 完整恢复 `/api/v1/flash-sales/*` 活动创建/激活/抢购/结果查询/恢复/关闭/对账（Inventory）与 `/api/v1/flash-sales/orders/{uid}/simulate-payment`（Order），单库 `/purchase/pg` 保持禁用 (`404`)。
   - 默认配置 `BT3_FLASH_SALE_TEST_MODE=false` / `BT3_FLASH_SALE_DEMO_MODE=false` 严格保持 fail-closed（线上默认 `/capabilities` 返回 `{"test_purchases": false}`），在完整闭环与万次对账验收通过后，支持在隔离 BT3 环境通过显式 opt-in 环境变量开启抢购演示/测试。
   - 前端 `schema.d.ts`、`discovery.ts`、`FlashResultPanel.vue` 与 `flashDisplay.test.ts` 已对齐 `PREPARING` / `QUEUED` / `PROCESSING` 语义与非终态轮询，严格保证 `202` 不被视为已落单。

---

## 6. 实际资源占用与 BT3-M5 实施入口

全量 41 项回归结束后实时采集（13 个常驻运行容器 + 4 个 `Exited (0)` 迁移容器，**未新增任何容器**）：

| 容器 | 状态 | 实测 RSS | 配置上限 (`mem_limit`) | 占用率 |
|---|---|---:|---:|---:|
| `booktrade-bt3-postgres-1` | Up (healthy) | `92.24 MiB` | `320 MiB` | 28.8% |
| `booktrade-bt3-redis-critical-1` | Up (healthy) | `6.12 MiB` | `192 MiB` | 3.2% |
| `booktrade-bt3-redis-cache-1` | Up (healthy) | `4.94 MiB` | `96 MiB` | 5.2% |
| `booktrade-bt3-rabbitmq-1` | Up (healthy) | `134.50 MiB` | `256 MiB` | 52.5% |
| `booktrade-bt3-gateway-1` | Up (healthy) | `17.64 MiB` | `64 MiB` | 27.6% |
| `booktrade-bt3-auth-api-1` | Up (healthy) | `84.85 MiB` | `160 MiB` | 53.0% |
| `booktrade-bt3-auth-worker-1` | Up (healthy) | `188.30 MiB` | `224 MiB` | 84.1% |
| `booktrade-bt3-catalog-api-1` | Up (healthy) | `78.88 MiB` | `160 MiB` | 49.3% |
| `booktrade-bt3-catalog-worker-1` | Up (healthy) | `73.54 MiB` | `144 MiB` | 51.1% |
| `booktrade-bt3-inventory-api-1` | Up (healthy) | `76.75 MiB` | `160 MiB` | 48.0% |
| `booktrade-bt3-inventory-worker-1` | Up (healthy) | `74.54 MiB` | `144 MiB` | 51.8% |
| `booktrade-bt3-order-api-1` | Up (healthy) | `71.98 MiB` | `160 MiB` | 45.0% |
| `booktrade-bt3-order-worker-1` | Up (healthy) | `70.72 MiB` | `144 MiB` | 49.1% |
| **合计（13 运行容器）** | **13/13 Healthy** | **`975.00 MiB`** | **`2,224 MiB`**（严格符合 M0 终态预算） | **43.8%** |

- **PostgreSQL 连接数**：4 个业务库空闲连接合计 **11 个**（`auth_db` 2、`catalog_db` 4、`inventory_db` 3、`order_db` 2），远低于 44 配置池上限与 `max_connections=150`（7.3%）。
- **宿主机与安全隔离**：WSL2 可用内存 **`4.2 GiB / 6.6 GiB`**（Swap 16 KiB）；8 个 `adaptive-rag-*` 容器全部健康零受扰；原 M5 等历史卷完好；Windows 计划任务 `BookTrade-Demo` 保持 `Disabled`、`WSL-Docker-Host` 保持 `Running`。
- **BT3-M5 实施入口（待明确授权后启动）**：
  - **`BT3-M5-T1`**：内部 HTTPX RPC 分阶段超时、有界重试、三态熔断器（`CLOSED/OPEN/HALF_OPEN`）与并发隔舱治理、优雅停机及 `auth-worker` 内存水位优化（当前 `188.3 MiB / 224 MiB`, 84.1%）。
  - **`BT3-M5-T2`**：OpenTelemetry 跨服务追踪（Nginx / FastAPI / HTTPX / RabbitMQ Outbox+Inbox / Redis Stream Span Link）与按需 `--profile observability`（OTel Collector / Jaeger / Prometheus / Grafana）指标告警。
  - **`BT3-M5-T3`**：全链路故障矩阵演练与证据汇总。
