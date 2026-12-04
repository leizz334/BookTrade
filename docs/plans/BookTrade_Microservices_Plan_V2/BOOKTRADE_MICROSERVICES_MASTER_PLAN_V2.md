# BookTrade 微服务架构改造执行计划 V2.0

> 目标：面向 Python 后端求职与实际工程落地，在完整保留原有业务语义、高并发抢购能力及一致性保障的前提下，将单体基线（`47f063fbd25d38f632bd9702ff94d8e5803613dd`）渐进演进为可独立部署、独立扩容、具备可靠跨服务一致性的四服务系统。
> 仓库：https://github.com/leizz334/fastapi-beyond-CRUD 。固定工作区 `D:\Code\fastapi\fastapi-beyond-CRUD`，复用 Conda `booktrade`、Windows + WSL2 (`Ubuntu-24.04`) + Docker Engine。保留已发布的 `main` 分支，在 `microservices` 分支演进。

## 1. 范围、核心架构决策与目标拓扑

保留 Vue 前端、JWT/RBAC、书目/书评/标签/收藏、热门排行榜与日 UV 统计、卖家商品与库存、普通订单、模拟支付、Redis Lua + Stream 限时抢购、Cache-Aside、事务 Outbox、Celery 及全部历史验收证据。采用**绞杀者模式（Strangler Fig）两步拆分**：
1. **`M1–M2` 阶段**：前置 Monorepo 包骨架、Nginx API 网关与 HTTPX 内部客户端，依次独立拆分 `Auth`、`Catalog`、`Trade`（暂将 `Listing/Order/Payment/FlashSale` 保留在 `trade_db` 单库事务内，建立书目/卖家本地读投影与 RabbitMQ 双通道可靠消息底座）。
2. **`M3–M4` 阶段**：将 `Trade` 拆分为 `Inventory` 与 `Order`，落地“先持久化 Saga + 同步幂等预留 RPC + 异常 202 恢复”普通下单、Pivot 模拟支付事务、以及跨服务异步抢购落单与恢复。

最终严格收敛为 **4 个业务微服务**（网关、Dispatcher/Consumer、Celery Worker/Beat、Stream Consumer 属于基础设施或服务内工作进程，不计作独立业务服务）：

| 最终服务 | 路由与业务边界 | 权威数据库 (`PostgreSQL 16`) | 投影 / 缓存 / 异步职责 |
|---|---|---|---|
| **Auth** | `/api/v1/auth/*`；用户、密码哈希、角色、邮箱验证、会话撤销与安全版本 | `auth_db` (`users`, `outbox_events`, `inbox_messages`) | 私钥签发非对称 JWT；认证 Redis (`jti`/`sid`/`user_ver`/限流)；邮件 Celery/Outbox；`/auth/me` 聚合 Catalog 摘要 |
| **Catalog** | `/api/v1/books/*`, `/reviews/*`, `/tags/*`, `/favorites/*`, `/analytics/uv` | `catalog_db` (`books` 含持久化删除状态, `reviews`, `tags`, `book_tags`, `book_favorites`, `outbox_events`, `inbox_messages`) | 独立匿名化盐值；详情缓存租约、ZSet 热榜、UV HLL；本地失效 Outbox + RabbitMQ `Book*/User*` 事件发布与删除屏障协调 |
| **Inventory** | `/api/v1/listings/*`, `/api/v1/flash-sales/*`（**不含** `/flash-sales/orders/*`）；内部预留与删书屏障接口 | `inventory_db` (`listings`, `inventory_reservations`, `flash_activities`, `flash_requests`, `book_catalog_projection`, `seller_projection`, `outbox_events`, `inbox_messages`) | 本地读投影支撑跨字段搜索/排序/分页与预留书名快照；关键 Redis Lua 准入 + Stream Consumer；活动开放期取消返库同步；RabbitMQ Outbox/Inbox |
| **Order** | `/api/v1/orders/*`, `/api/v1/flash-sales/orders/{order_uid}/simulate-payment` | `order_db` (`orders`, `order_items`, `order_payments`, `saga_operations`, `outbox_events`, `inbox_messages`) | 普通下单持久化 Saga + 同步幂等预留 RPC；支付 Pivot 事务与取消/超时唯一裁决；抢购订单异步落单；超时/未决 Saga 扫描与 RabbitMQ Outbox/Inbox |

### V2.0 九项关键架构修正摘要

1. **读投影支撑本地关联查询**：在 `Trade/Inventory` 维护 `book_catalog_projection` 与 `seller_projection`，支持 `GET /listings?q=...` 与公开抢购页的单库索引过滤、排序、分页，并为库存预留直接提供本地 `book_title` 快照；通过 RabbitMQ + Outbox/Inbox + 单调版本号同步，支持全量/增量重建与对账。
2. **书目删除与商品上架并发一致性**：弃用无锁远程预检，采用 `Catalog` 持久化 `DELETING` 操作 + 同步调用 `Trade/Inventory` 内部屏障接口对 `book_catalog_projection` 加 `FOR UPDATE` 行锁检查关联 `Listing` 并写入 `deletion_barrier`，处理崩溃续跑与迟到乱序事件。
3. **双通道 Outbox 语义隔离**：严格区分 **RabbitMQ Outbox**（收到 Broker Publisher Confirm 且未触发 `basic.return` 即标为 `PUBLISHED`，结束中继职责）与 **Celery/本地外部副作用 Outbox**（保留既有 `DELIVERED -> COMPLETED` 回执闭环）；跨服务业务终态由 `Saga / Order / FlashRequest` 独立追踪。
4. **普通下单“先落 Saga + 同步幂等预留 RPC + 异常 202”**：Order 先在本地事务持久化 `PROCESSING` 订单与确定性 `reservation_id` 的 Saga 记录以抢占 `(buyer_uid, idempotency_key)`，再调 Inventory 同步预留 RPC；正常路径立即返回 `201/200 PENDING_PAYMENT` 或原业务 `404/409`，超时/未知返回 `202 PROCESSING` 并支持查询与后台恢复。
5. **支付采用 Pivot Transaction**：预留成功后库存已锁定且 Inventory 不擅自过期释放；支付、取消与超时由 Order 本地行锁/CAS **唯一互斥裁决**。支付在 Order 本地同事务落 `PAID`、`OrderPayment` 与 `CommitReservation` Outbox 并同步返回 `PaymentReceipt`，**不引入 `PAYMENT_PROCESSING` 中间态**；Inventory 异步幂等完成 `RESERVED -> COMMITTED` 核销。
6. **非对称分布式鉴权与抢购免 RPC**：采用非对称 JWT（`Ed25519`/`RS256`，`PyJWT[crypto]`），各服务本地公钥验签 + 认证 Redis 安全状态（`sid`/`jti`/`user_ver`）校验；**抢购路径严禁逐请求同步调用 Auth**；高敏管理操作按需权威核验；安全状态 Redis 不可达时 fail-closed（`503`）。
7. **路由修正与前端随阶段演进**：`/api/v1/flash-sales/orders/{order_uid}/simulate-payment` 由网关精确路由至 `Order`；`/api/v1/analytics/uv` 明确归属 `Catalog` 并使用目录独立盐值；抢购显式区分入队前未决态（`PREPARING -> 503`）与入队后跨服务处理中（`PROCESSING -> 202`）。必要的前端兼容修改随 `M3-T2`、`M4-T2` 同步落地，不在阶段间留置破损前端。
8. **网关与骨架前置至 M1**：`M1-T1` 先落地 Monorepo 包结构（`services/*` + `libs/bt_common`）、Nginx 动态 DNS 网关（复用 `nginx:1.28-alpine` 原生 `upstream ... resolve`）及基础 HTTPX 客户端，避免临时接口和重复重构。
9. **WSL2 实测资源与连接池治理**：基于实测 WSL2 `6.6 GiB` 内存 / `16` 核及共享宿主上已运行的 8 个 Adaptive-RAG 容器（占用宿主机 `8000`/`8001` 端口），严格控制容器规模、内存限额与单 PostgreSQL 实例总连接池预算，合并同服务内适合共享事件循环的异步中继/消费/扫描任务，同时保留已验证的 Celery 机制。

```mermaid
flowchart TB
    Vue[Vue 前端] --> N[Nginx API 网关 :18180]
    N -->|/api/v1/auth/*| A[Auth Service]
    N -->|/api/v1/books,reviews,tags,favorites,analytics/*| C[Catalog Service]
    N -->|/api/v1/listings,flash-sales/*| I[Inventory Service]
    N -->|/api/v1/orders/* 及 /flash-sales/orders/*/simulate-payment| O[Order Service]
    A --> AD[(auth_db)]
    C --> CD[(catalog_db)]
    I --> ID[(inventory_db + 书目/卖家读投影)]
    O --> OD[(order_db + saga_operations)]
    A -. HTTPX 读用户书目/评论摘要 .-> C
    C -. HTTPX 删书屏障行锁协调 .-> I
    O -. HTTPX 同步幂等预留/对账查询 .-> I
    A --> MQ[RabbitMQ 持久化事件/命令总线]
    C --> MQ
    I <--> MQ
    O <--> MQ
    A <--> AR[(Critical Redis: 认证安全态/限流/Celery)]
    C <--> CR[(Cache Redis: 详情缓存/热榜 ZSet/UV HLL)]
    I <--> AR
    A -. OTLP .-> OBS[OTel Collector / Jaeger / Prometheus / Grafana]
    C -. OTLP .-> OBS
    I -. OTLP .-> OBS
    O -. OTLP .-> OBS
```

物理单点披露：本地采用单专用 PostgreSQL 实例（4 独立数据库 + 4 独立非超级用户角色）、`redis-critical`（`noeviction` + AOF）、`redis-cache`（`allkeys-lru`）、单节点 RabbitMQ 与单节点 Nginx，明确披露基础设施单点范围，绝不宣称整栈物理 HA。暂不引入 Kubernetes、Kafka、Nacos/Consul、Service Mesh、真实外部支付或 Event Sourcing。

## 2. 里程碑及执行顺序

| 里程碑 | 阶段目标 | 前置 | 任务数 |
|---|---|---|---:|
| BT3-M0 | 基线审计、服务边界与契约冻结 | 无 | 2 |
| BT3-M1 | Monorepo 网关底座与 Auth/Catalog 渐进拆分 | BT3-M0 | 3 |
| BT3-M2 | RabbitMQ 双通道可靠消息、Trade 独立与读投影 | BT3-M1 | 3 |
| BT3-M3 | Order/Inventory 拆分、同步预留 RPC 与 Pivot Saga | BT3-M2 | 4 |
| BT3-M4 | Redis 异步抢购跨服务迁移与恢复 | BT3-M3 | 3 |
| BT3-M5 | 服务治理、资源预算与全链路故障演练 | BT3-M4 | 3 |
| BT3-M6 | 演示迁移、性能对照与最终交付 | BT3-M5 | 3 |

严格依赖链：`BT3-M0 → BT3-M1 → BT3-M2 → BT3-M3 → BT3-M4 → BT3-M5 → BT3-M6`，共 21 项原子任务。每阶段获明确授权后按依赖逐项推进，未经授权绝不跨阶段开始下一里程碑。M3/M4 未完成分布式交易与对账闭环前，新交易写入入口受门禁保护，保留上一阶段可运行基线。

## 3. 功能任务（21 项）

### BT3-M0：基线审计、服务边界与契约冻结

| 任务 ID / 功能 | 实施内容 | 验收标准 | 额外依赖 |
|---|---|---|---|
| BT3-M0-T1 基线审计与恢复入口 | 核实发布 SHA `47f063f`、Git 分支、AGENTS、现有 194 项后端测试与 38 项前端单测、36 个 API 路由、11 张 ORM 表及外键、Redis 键空间、Outbox/Celery/Stream 链路、WSL2 内存/容器/端口占用；从 `main` 创建 `microservices` 分支，将 BT3 V2 21 项任务增量导入 `feature-list.json`；使用隔离回归容器完成真实冒烟与基线核验后安全停机。 | 基线完全可复现；隔离 PG/Redis + 前端静态/单测及发布安全校验通过；盘点全部跨模块耦合、缺失依赖（如 `cryptography`、`aio-pika`、OTel）与宿主机端口避让规则；不污染原 demo、不触碰其他项目容器。 | 无 |
| BT3-M0-T2 服务所有权、V2 契约与资源预算冻结 | 冻结 4 服务表/字段/路由/事件/Redis 命名空间矩阵、Monorepo 目录方案、读投影同步与重建规则、删书屏障状态机、双通道 Outbox/Inbox 协议、普通订单同步预留+异常 202 Saga、支付 Pivot 协议、非对称分级鉴权、抢购状态码拆分、WSL2 容器内存与单 PG 总连接池预算及迁移/回退 ADR。 | 每张业务表唯一写入者、零跨库 FK/JOIN/ORM 共享；所有路由（含 `/analytics/uv`、`/flash-sales/orders/{uid}/simulate-payment`、`/auth/me`）归属与降级语义无歧义；PG 总连接预算 ≤ `max_connections` 安全阈值；输出冻结文档与可执行验收命令。 | BT3-M0-T1 |

### BT3-M1：Monorepo 网关底座与 Auth/Catalog 渐进拆分

| 任务 ID / 功能 | 实施内容 | 验收标准 | 额外依赖 |
|---|---|---|---|
| BT3-M1-T1 Monorepo 骨架、Nginx 网关与基础 HTTPX 客户端 | 建立 `services/` 与共享薄库 `libs/bt_common/`（错误信封、请求上下文、公钥验签接口、基础 HTTPX 客户端）；配置独立 Compose 项目与 Nginx `1.28` `resolve` 动态上游网关，按 V2 路由表转发（未拆分路由指向兼容后端），剥离外部伪造内部身份头；实现带连接池、超时、服务凭证及安全读重试的内部 HTTPX 客户端。 | 通过统一网关入口完整跑通既有 API 冒烟；容器重建 IP 变更自动恢复；外部访问内部 `/internal/*` 返回 404/403，伪造内部请求头被覆盖；修改单一服务目录不破坏其他服务包边界。 | 无 |
| BT3-M1-T2 Auth 独立服务与非对称分级鉴权 | 拆分 `services/auth`、`auth_db` 独立角色与 Alembic；引入 `PyJWT[crypto]` 非对称签名（私钥仅驻留 Auth，下游仅持公钥）；Access Token 携带 `role`/`is_verified`/`cred_ver`，下游本地验签 + 认证 Redis 检查 `sid`/`jti`/`user_ver`；密码重置或封禁递增 `user_ver`；保留验证邮件 Outbox/Celery；`/auth/me` 经内部 HTTPX 聚合 Catalog 书目与书评摘要。 | 注册/验证/登录/刷新/注销/改密撤销、伪造与过期令牌拒绝全部通过；高并发验签路径无 Auth HTTP 调用；认证 Redis 故障时受保护接口 fail-closed 返回 `503`；非认证公开接口不因 Auth 停机失败；跨库访问被 PG 权限拒绝。 | BT3-M1-T1 |
| BT3-M1-T3 Catalog 独立服务与书目删除屏障 | 拆分 `services/catalog`、`catalog_db` 独立角色与 Alembic，接管 Book/Review/Tag/Favorite 与 `/analytics/uv`；将排行榜与 UV 匿名化盐值独立为 `CATALOG_TELEMETRY_SECRET`；保留详情缓存租约、回源限流与本地失效 Outbox；落地持久化 `DELETING` 状态 + 调用交易侧删除屏障行锁协议，支持删书中断恢复。 | 搜索/详情/分类/书评/收藏/热榜/UV 回归通过；缓存击穿与缓存离线保护保持；高并发“删书 + 上架同一本书”严格互斥，存在商品返回 `BookHasListings (409)`，无孤儿商品，崩溃重启可收敛 `DELETING` 记录。 | BT3-M1-T2 |

### BT3-M2：RabbitMQ 双通道可靠消息、Trade 独立与读投影

| 任务 ID / 功能 | 实施内容 | 验收标准 | 额外依赖 |
|---|---|---|---|
| BT3-M2-T1 RabbitMQ 与双通道 Outbox/Inbox | 部署隔离 RabbitMQ，声明持久化 exchange/queue/DLQ；扩展 Outbox 支持 `RABBITMQ`（Publisher Confirm + `mandatory` 不可路由检测后置 `PUBLISHED`，严禁沿用 120s 本地回执重投）与 `LOCAL_CELERY`（保留本地外部副作用 `DELIVERED -> COMPLETED`）双通道；落地消费端 Inbox `(consumer, message_id)` 唯一约束与业务更新同事务提交后 ACK、指数退避、DLQ 告警与授权重放。 | 注入提交后发布前崩溃、confirm 丢失、不可路由、消费提交后 ACK 前崩溃、重复/乱序与毒消息；`RABBITMQ` 消息不会因无同库 worker 回执而每 120s 误重投；零重复副作用，死信可查可重放。 | 无 |
| BT3-M2-T2 Trade 独立服务与书目/卖家读投影 | 拆分 `services/trade`、`trade_db` 独立角色与 Alembic（暂含 Listing/Order/Payment/FlashSale）；建立 `book_catalog_projection` 与 `seller_projection` 只读投影表，改造商品列表搜索/排序/分页、公开抢购查询及下单书名快照改读本地投影；经 RabbitMQ + Outbox/Inbox 消费 `BookCreated/Updated/Deleted` 与 `UserCreated/Updated` 单调版本事件，配套投影全量/增量重建与对账命令。 | 商品跨字段关键词搜索、筛选、排序、分页单库索引命中且零远程 N+1；乱序/迟到旧版本事件与删除屏障后事件不回退新状态；投影损毁后可通过命令重放对账恢复一致；普通订单与抢购本地事务回归通过。 | BT3-M2-T1 |
| BT3-M2-T3 三服务快照迁移、投影对账与网关切换 | 编写只读快照迁移工具，从保留快照幂等导入 `auth_db`、`catalog_db`、`trade_db` 并构建初始读投影，全量下线单体兼容回退路由；核验重复运行零新增零覆盖；验证单服务独立构建、独立迁移与局部故障隔离。 | 300 书/50 用户/600 商品/300+ 历史订单及支付快照迁移前后计数、金额、库存、投影指纹差异均为 0；原 demo 库与卷零修改；停 `Catalog` 不影响已登录用户查个人订单，停 `Trade` 不影响书目浏览。 | BT3-M2-T2 |

### BT3-M3：Order/Inventory 拆分、同步预留 RPC 与 Pivot Saga

| 任务 ID / 功能 | 实施内容 | 验收标准 | 额外依赖 |
|---|---|---|---|
| BT3-M3-T1 数据拆分、读投影下沉与库存预留账本 | 将 `Trade` 拆为 `services/inventory` (`inventory_db`) 与 `services/order` (`order_db`)，读投影随商品下沉至 Inventory；建立 `inventory_reservations` 账本（唯一 `reservation_id`、关联 `order_uid`、`RESERVED/COMMITTED/RELEASED/REJECTED` 互斥状态及防悬挂取消墓碑）；完成 `trade_db` 到双库的幂等迁移与对账，新交易入口暂由开关保护。 | 四服务各自独立 DB、角色、Alembic 与镜像层；历史订单/商品/活动/预留迁移对账零差异；并发预留零超卖，重复预留/核销/释放幂等，释放先到可阻止迟到预留锁库。 | 无 |
| BT3-M3-T2 普通下单同步幂等预留 RPC、Saga 恢复与前端兼容 | Order 先同事务持久化 `PROCESSING` 订单（允许待定快照与待定 `expires_at`）及 `saga_operations` 记录（抢占买家幂等键与稳定 `reservation_id`），再发起 HTTPX 同步幂等预留 RPC：成功即同请求推进 `PENDING_PAYMENT` 返回 `201/200`，确定业务拒绝落 `FAILED` 并透传原 `404/409` 错误；超时/未知返回 `202 PROCESSING`。同步更新 Vue 下单与订单详情页支持 `202 PROCESSING` 有界退避轮询与幂等键保持。 | 正常下单保持原同步延迟与 `201/200/404/409` 体验；同键异参 `409`；注入预留成功后网络超时或 Order 崩溃，客户端收到 `202` 后经轮询与后台 Saga 对账收敛至唯一有效订单或安全释放；前端 Vitest 与类型/构建检查同步通过。 | BT3-M3-T1 |
| BT3-M3-T3 支付 Pivot 事务、取消与超时唯一裁决 | Order 以本地行锁/CAS 唯一裁决 `PENDING_PAYMENT` 的支付、取消与 Beat/定时超时：支付作为 **Pivot Transaction** 在 `order_db` 同事务校验有效期与签名、写入唯一 `OrderPayment(txn_id)`、更新 `PAID` 并写入 `CommitReservation` Outbox，同步返回 `200 PaymentReceipt`（不设 `PAYMENT_PROCESSING`）；取消/超时更新 `CANCELLED` 并写 `ReleaseReservation` Outbox；Inventory 经 RabbitMQ Inbox 异步幂等完成 `COMMITTED` 或 `RELEASED`。 | 支付与取消/超时高并发竞争仅一方胜出；重复支付回调幂等返回原回执、异参冲突 `409`；MQ 延迟或重启后库存最终核销/返还一致，无二扣、无二返、无负库存。 | BT3-M3-T2 |
| BT3-M3-T4 Saga 对账恢复及普通交易切换验收 | 实现持久化未决 Saga 扫描、超时未知预留查询恢复、长期未核销 `RESERVED` 告警与跨服务 API 对账工具（超过自动恢复预算标 `BLOCKED` 告警，禁静默删改）；完成真实故障注入验收并正式切换网关普通交易流量至 `Order` + `Inventory`。 | 在真实 PG + RabbitMQ 下通过并发下单、杀进程、Broker 暂停、网络超时故障测试，超卖、重复扣返、金额错配与未收敛可恢复 Saga 均为 0；外部普通交易 API 与前端下单支付取消流程完整回归通过。 | BT3-M3-T3 |

### BT3-M4：Redis 异步抢购跨服务迁移与恢复

| 任务 ID / 功能 | 实施内容 | 验收标准 | 额外依赖 |
|---|---|---|---|
| BT3-M4-T1 活动库存、免 RPC 抢购准入与状态码分离 | Inventory 独占活动划拨、代次、Lua 准入与 Stream；抢购入口严格使用本地公钥验签 + 认证 Redis 安全态检查（**零 Auth HTTP RPC**）；拆分 Redis 入队前准备态 `PREPARING`（`503` + `repair.lua` 修复）与入队后跨服务处理态 `PROCESSING`（幂等重放与查询返回 `202`/处理中）；明确隔离对照口策略。 | 活动创建/激活门禁、同代次幂等、旧代次拒绝、普通库存与活动配额并发划拨通过；`XADD` 异常修复保持；压测验证抢购准入阶段对 `Auth` 服务 HTTP 请求数为 0；默认与生产门禁保持关闭。 | 无 |
| BT3-M4-T2 跨服务异步落单、补偿与前端状态对齐 | Inventory Stream Consumer 同事务持久化 `FlashRequest(PROCESSING)`、活动库存预留与 `FlashStockReserved` Outbox 后 `XACK`；Order 经 RabbitMQ Inbox 幂等创建 `PENDING_PAYMENT` 抢购单（维持 `(flash_activity_uid, buyer_uid)` 唯一）并回传 `FlashOrderCreated/Rejected`；Inventory 确认关联 `order_uid` 后才更新 `SUCCEEDED` 并同步 Redis；网关将 `/api/v1/flash-sales/orders/{order_uid}/simulate-payment` 精确路由至 Order，同步完成前端抢购状态展示与轮询兼容。 | `202` 严格不等于落单；Stream/MQ 重复投递、双库提交边界崩溃、迟到消息、页面刷新断网均只产生最多一笔合法订单或明确失败返库；开放活动取消经 Order `ReleaseReservation` → Inventory 返活动池并经本地 Outbox 回补 Redis；前端单测与构建通过。 | BT3-M4-T1 |
| BT3-M4-T3 抢购关闭、Redis 重建及万级请求对账验收 | 协调活动 `CLOSING -> CLOSED` 可重入关闭、跨服务在途 `PROCESSING` 请求收敛、Redis 丢失暂停与代次递增加围栏重建；关闭后待支付抢购单取消/超时直接归还普通库存；完成 100 配额 / 10,000 次有效请求并发及故障恢复验收。 | 100 配额、10,000 合格请求无故障精确落 100 单；重复键/重复消息/关活动与支付取消并发下超卖、重复扣返、PG/Redis/Order 对账差异均为 0；仅在本任务通过后允许隔离 opt-in 抢购演示开启。 | BT3-M4-T2 |

### BT3-M5：服务治理、资源预算与全链路故障演练

| 任务 ID / 功能 | 实施内容 | 验收标准 | 额外依赖 |
|---|---|---|---|
| BT3-M5-T1 超时重试、熔断隔舱与 WSL2 资源连接治理 | 为内部 HTTPX RPC 落地分阶段超时、仅针对安全读/持久化幂等命令的有界重试、三态熔断器（`CLOSED/OPEN/HALF_OPEN`）与并发隔舱；按 WSL2 `6.6 GiB` 实测预算落实各容器 `mem_limit`、单 PG 连接池配额及服务内异步协程合并（保留已验证 Celery 消费探针机制）；实现消费者与 API 优雅停机。 | 慢响应与断网注入不引发重试风暴或连接池雪崩，熔断半开恢复正常；实测全栈常驻内存与峰值 PG 连接数严格在预算上限内，宿主其他项目容器零受扰；读降级显式可控，交易与鉴权绝不降级绕过。 | 无 |
| BT3-M5-T2 OpenTelemetry 跨服务追踪与指标告警 | 在 Nginx、FastAPI、HTTPX、RabbitMQ Outbox/Inbox、Redis Stream 透传 W3C `traceparent`（异步延迟处理使用 Span Link）；按需 profile 部署轻量 OTel Collector + Jaeger + Prometheus + Grafana，关联 `trace_id/order_uid/reservation_id/saga_id/event_id`，建立 Saga 积压、未核销预留、DLQ、投影延迟与连接池告警。 | 真实采集并查回普通订单（含超时恢复分支）与跨服务抢购完整调用链；准确区分入口受理、MQ 发布确认与业务终态指标；无高基数标签爆炸与敏感凭据泄露。 | BT3-M5-T1 |
| BT3-M5-T3 全链路故障矩阵演练 | 执行单服务重启、RPC 超时、RabbitMQ/Redis/PG 中断、删书与上架并发崩溃、迟到旧版本投影事件、支付与取消竞争、DLQ 重放及网关伪造头攻击演练；实测单点故障影响面与恢复时长。 | 输出完整故障演练证据矩阵：恢复后所有可收敛状态自动归零，超限异常明确标 `BLOCKED` 告警；库存守恒、一人一单、金额快照、RBAC 权限不变量 100% 成立。 | BT3-M5-T2 |

### BT3-M6：演示迁移、性能对照与最终交付

| 任务 ID / 功能 | 实施内容 | 验收标准 | 额外依赖 |
|---|---|---|---|
| BT3-M6-T1 全链路浏览器验收与独立微服务演示迁移 | 基于独立 Compose 项目与只读种子快照完成微服务演示环境一键启停与隔离抢购开关脚本；收口前后端联调细节，在真实 Chromium（桌面 `1440px` + 移动 `390px`）完成全工作流验收。 | 登录、书目浏览搜索、上架、普通下单（含同步成功与未知轮询恢复）、模拟支付/取消、抢购、热榜与收藏全部通过；前端检查与单测全绿；原单体 `BookTrade-Demo` 数据与配置零污染。 | 无 |
| BT3-M6-T2 性能对照矩阵与全量回归 | 按第 5 节同资源口径执行 5 组对照实验（每组 ≥3 轮保存原始 CSV/JSON）；完成四服务真实集成测试、原 194 项后端测试语义映射全量回归、前端单测与 Playwright E2E，核心自有业务代码覆盖率 ≥80%。 | 原始实验数据可复算；10,000 请求/100 配额抢购及普通交易并发零超卖、零对账差异；客观量化局部扩容与故障隔离收益，诚实记录跨服务序列化与网络开销。 | BT3-M6-T1 |
| BT3-M6-T3 README、独立部署手册与交付门禁 | 更新四服务架构图、V2 契约、Saga/投影/抢购时序图、实测性能对照、资源预算与排障手册；补齐分服务与集成 CI 校验，运行全历史秘密扫描与新隔离环境冷启动复验。 | 按文档可一键复现冷启动与健康检查；`validate_release` / `release_check` 级安全与配置检查全绿，无任何私有凭据入库；停留在本地提交，等待明确授权后再执行 push 或合并 `main`。 | BT3-M6-T2 |

## 4. 不可变业务与技术契约

完整契约见同目录 [`MICROSERVICE_TRANSACTION_CONTRACT_V2.md`](MICROSERVICE_TRANSACTION_CONTRACT_V2.md)，核心铁律：
- **单一写入所有权**：每张业务表仅归属单一微服务写入；跨服务展示与关联搜索走本地版本化只读投影或批量内部读 API，严禁跨库 SQL JOIN/FK 或共享 ORM Metadata。
- **删书与上架强互斥**：书目删除必须先经交易侧投影行锁建立删除屏障，存在关联商品必返 `409`，严禁出现无书目的孤儿商品。
- **双通道消息与幂等**：RabbitMQ Publisher Confirm 仅代表投递成功（`PUBLISHED`），不代表消费端业务完成；消费端必走 Inbox 唯一约束同事务去重，提交后才 `ACK`。
- **先持久化后远程调用**：普通下单在发起库存预留 RPC 前必须先提交本地 `PROCESSING` 订单与 Saga 记录；数据库行锁事务内严禁夹带跨服务 HTTP/MQ 网络等待。
- **Pivot 唯一裁决与库存守恒**：支付、取消与过期由 `Order` 本地互斥裁决；支付本地提交即终态 `PAID` 并异步驱动幂等库存核销；普通可售、普通预留、活动可售、活动预留、活动已售与归还严格满足守恒公式。

## 5. 压测与验收口径

| 对照实验组 | 核心观测指标 |
|---|---|
| 1. 单体基线 vs 四服务基线（同总 CPU/内存预算、同业务语义） | 业务终态完成 TPS、HTTP P50/P95/P99、错误率、各容器 RSS/CPU、PG 连接与内部 RPC 次数 |
| 2. 固定总资源下整栈副本扩容 vs 仅热点服务（Catalog 或 Inventory/Order）定向扩容 | 瓶颈服务转移、终态吞吐变化、尾延迟收敛与单位内存收益 |
| 3. 单体本地事务下单 vs V2 同步预留 RPC + Pivot 支付 Saga（含超时回退 202 注入） | 正常路径延迟增量、提交 TPS、超时注入下 202 收敛时间、未核销预留积压清空时间、零不一致证明 |
| 4. 单体 Redis 抢购 vs 跨服务免 Auth-RPC Redis + RabbitMQ 抢购 | 10,000 请求/100 配额准确性、准入 QPS、Order 真实落单 TPS、端到端确认延迟、Auth RPC=0 验证、对账差=0 |
| 5. 同类依赖故障域对照（如 Catalog 缓存/DB 故障或单服务重启） | 无关链路（如已登录订单查询/支付 vs 书目详情）可用率、熔断隔离效果、恢复时长、DLQ 与对账 |

实验铁律：仅在 `M6-T2` 运行正式全量矩阵（`M0` 冻结基线与预算，不跑全量 Locust）；每组固定随机种子、测试数据集与预热窗口，至少重复 3 轮取中位数并保留全部原始日志；严格以 PG 持久化的有效订单数计算真实落单吞吐，绝不把 `202` 计入成交 TPS。

## 6. WSL2 资源治理与跨 Session 执行协议

- **宿主机避让红线**：WSL2 实测总内存 `6.6 GiB`，宿主共享运行着 8 个 `adaptive-rag-*` 容器（占用 `127.0.0.1:8000` 与 `8001`）及 `WSL-Docker-Host` 计划任务。BT3 严禁绑定宿主机 `8000/8001`、严禁触碰非本项目容器与卷、严禁修改原 `BookTrade-Demo`（`5181`/`18105`）配置与数据卷、严禁执行 `docker system prune`、`down -v` 或 `FLUSHALL`。
- **微服务栈资源与连接上限**：默认运行态总内存限额控制在 **`≤ 2.2 GiB`**（观测栈 OTel/Jaeger/Prometheus/Grafana 放入按需 `--profile observability`，额外预算 `≤ 1.0 GiB`）；共享单 PostgreSQL `max_connections=150`，四服务 API + 后台异步进程总连接池上限控制在 **`≤ 60`** 连接以内（具体配额见契约与 M0-T2 ADR）。
- **任务状态与 Git 纪律**：遵循 `AGENTS.md`。在既有 `feature-list.json` 增量维护 `BT3-*` 21 项任务，保留 `BT2`、`DEMO-CATALOG`、`RELEASE-FREEZE` 全部记录；状态仅用 `NOT_STARTED / IN_PROGRESS / BLOCKED / PASS`（仅真实测试通过后标 `PASS` 与 `passes: true`）。固定单 Worktree 串行开发，每完成一项提交一次（附任务 ID、通过 `release_check` 秘密扫描），同步记录 `progress.txt`。未经明确授权绝不跨里程碑、绝不 push 或合并 `main`。
