# BookTrade · 分布式二手书交易与限时抢购系统

[![CI](https://github.com/leizz334/fastapi-beyond-CRUD/actions/workflows/ci.yml/badge.svg)](https://github.com/leizz334/fastapi-beyond-CRUD/actions/workflows/ci.yml)

BookTrade 是一个基于 **FastAPI + Vue 3** 构建的二手书交易与限时抢购系统。项目在同一仓库内完整保留了模块化单体基线（`main` 分支）与拆分为 **Auth、Catalog、Inventory、Order** 四个独立领域服务的微服务架构（`microservices` 分支），重点聚焦跨库一致性、库存守恒、幂等容错、消息可靠投递与故障爆炸半径隔离。

**[快速启动](#快速启动) · [项目技术流程文档](docs/architecture/PROJECT_FLOW_ZH.md) · [部署与运维手册](docs/operations/deployment.md) · [性能对照报告](docs/performance/BT3-M6-PERFORMANCE.md) · [架构与契约规范](docs/reports/bt3/BT3-M0-T2-ownership-and-contract-freeze.md) · [最终验收报告](docs/reports/bt3/BT3-M6-FINAL-ACCEPTANCE.md)**

> **安全边界说明**：项目支付流程为带 HMAC 签名的模拟支付；限时抢购写入与模拟支付接口默认关闭（`FLASH_SALE_TEST_MODE=false`、`FLASH_SALE_DEMO_MODE=false`），仅允许在隔离测试环境或显式启用的独立演示栈中按需开启。

---

## 核心业务功能

- **账户与分布式鉴权（Auth）**：邮箱注册、邮件令牌验证、密码找回、登录与 Refresh Token 轮换；基于 **Ed25519（`EdDSA`）非对称 JWT + `redis-critical` 安全状态位** 实现下游服务本地验签与会话/版本号即时吊销。
- **书目检索与社区互动（Catalog）**：支持书名、作者、ISBN、语言及标签检索；书目详情多级防击穿缓存、ZSet 日榜/周榜热门排行、可选 HyperLogLog 日独立访客统计、用户收藏夹及书评管理。
- **二手商品市场与库存账本（Inventory）**：卖家上架、品相分级、调价、上下架与库存调整；通过本地只读投影（`book_catalog_projection`、`seller_projection`）单库完成市场分页检索，配合三阶段行锁屏障阻止存在关联商品的书目被误删。
- **普通交易与 Saga 结算（Order + Inventory）**：`Idempotency-Key` 幂等建单、Persist-First Saga 同步预留与超时 `202 Accepted` 自动恢复、单事务 **Payment Pivot** 支付确认、买家主动取消及后台超时自动关单返库。
- **高并发限时抢购（Inventory + Order）**：独立活动库存划拨、**零内部 Auth RPC** 的 Redis Lua 原子准入与一人一单校验、Redis Stream 削峰预留、RabbitMQ 跨服务异步落单、前端状态轮询与活动关闭/代次重建库存对账。

---

## 技术栈

| 层次 | 技术选型 |
| --- | --- |
| **服务与契约** | Python 3.11、FastAPI、Pydantic v2、HTTPX（连接池 / 超时预算 / 三态熔断 / 并发隔舱） |
| **持久化与迁移** | PostgreSQL 16（四服务独立库/独立非超管角色）、SQLModel / SQLAlchemy 2.0 Async、`asyncpg`、Alembic |
| **缓存与关键状态** | Redis 7 双实例隔离：`redis-cache`（`allkeys-lru` 缓存、ZSet 热榜、HLL UV）与 `redis-critical`（`noeviction` + AOF 鉴权状态、Lua 抢购账本、Redis Stream） |
| **异步消息与任务** | RabbitMQ 3.13（Publisher Confirms + `mandatory` 路由检测 + 死信队列）、双通道事务 Outbox / 幂等 Inbox、Celery（Auth 邮件投递） |
| **前端应用** | Vue 3、TypeScript、Vite、Pinia、Vue Router、PrimeVue、Tailwind CSS |
| **网关与可观测性** | Nginx 1.28（动态 DNS 解析与限流）、OpenTelemetry、Jaeger、Prometheus、Grafana、Docker Compose |
| **测试与压测** | Pytest、Vitest、Playwright（真实 Chromium）、Locust、Ruff、ESLint、GitHub Actions |

---

## 四服务系统架构

```mermaid
flowchart TB
  Browser["Vue 3 Web 客户端"] --> Gateway["Nginx 1.28 API Gateway<br/>动态 DNS / 限流 / 剥离 X-Internal-*"]

  Gateway -->|"/api/v1/auth/*"| AuthAPI["auth-api"]
  Gateway -->|"/api/v1/books|reviews|tags|favorites|analytics/*"| CatalogAPI["catalog-api"]
  Gateway -->|"/api/v1/listings/* & /api/v1/flash-sales/*"| InventoryAPI["inventory-api"]
  Gateway -->|"/api/v1/orders/* & /api/v1/flash-sales/orders/*"| OrderAPI["order-api"]

  AuthAPI --> AuthDB[("auth_db<br/>users / outbox")]
  CatalogAPI --> CatalogDB[("catalog_db<br/>books / reviews / tags / favorites / outbox")]
  InventoryAPI --> InventoryDB[("inventory_db<br/>listings / reservations / flash_* / projections / outbox / inbox")]
  OrderAPI --> OrderDB[("order_db<br/>orders / order_items / payments / saga_operations / outbox / inbox")]

  CatalogAPI <-->|"Cache-Aside / ZSet / HLL"| RedisCache[("redis-cache<br/>allkeys-lru")]
  AuthAPI & CatalogAPI & InventoryAPI & OrderAPI <-->|"安全版本 / 限流 / Lua + Stream"| RedisCrit[("redis-critical<br/>noeviction + AOF")]

  OrderAPI -->|"HMAC 同步预留 / 查询 RPC"| InventoryAPI
  CatalogAPI -->|"三阶段删除屏障 RPC"| InventoryAPI
  AuthAPI -->|"个人贡献聚合 RPC"| CatalogAPI

  AuthWorker["auth-worker<br/>Celery + Outbox Relay"] <--> AuthDB
  CatalogWorker["catalog-worker<br/>Outbox + 删除屏障恢复"] <--> CatalogDB
  InventoryWorker["inventory-worker<br/>Stream + Inbox + Outbox"] <--> InventoryDB
  OrderWorker["order-worker<br/>Saga 恢复 + 超时扫描 + Inbox/Outbox"] <--> OrderDB

  InventoryWorker <-->|"XREADGROUP / XAUTOCLAIM"| RedisCrit
  AuthWorker & CatalogWorker & InventoryWorker & OrderWorker <-->|"bt3.events / bt3.commands / bt3.dlx"| MQ[["RabbitMQ 3.13"]]

  AuthAPI & CatalogAPI & InventoryAPI & OrderAPI & InventoryWorker & OrderWorker -.->|"OTLP W3C Trace"| OTel["OTel Collector -> Jaeger"]
  Prom["Prometheus -> Grafana"] -.->|"Scrape /metrics"| AuthAPI & CatalogAPI & InventoryAPI & OrderAPI & InventoryWorker & OrderWorker
```

---

## 核心工程特性

1. **严格的四库物理隔离与版本化读投影**：四个微服务各自拥有独立的 PostgreSQL 数据库、Alembic 迁移链与最小权限账号，无任何跨库 SQL 或外键。`inventory_db` 通过消费 `book.upserted.v1`、`book.deleted.v1`、`user.upserted.v1` 维护单调递增版本（`source_version`）读投影，使商品市场在 `catalog-api` 宕机时仍保持 `100%` 可读。
2. **无跨网长事务的 Persist-First Saga 与 Payment Pivot**：
   - 普通下单先在 `order_db` 持久化 `saga_operations(IN_FLIGHT, RESERVING)` 并立即提交释放锁，随后调用 `inventory-api` 幂等预留 RPC；遇上游超时不盲目发补偿，而是返回 `202 Accepted` 由 `order-worker` 先探活（`GET`）再收敛，超时放弃时写入取消墓碑（Cancel Tombstone）拦截迟到请求。
   - 支付采用单库事务 **Payment Pivot**：在同一 `order_db` 事务中锁定订单、校验金额与有效期、幂等写入 `order_payments`、置为 `PAID` 并写入 `inventory.commit_reservation.v1` Outbox，即使 RabbitMQ 短暂中断也不阻塞支付成功。
3. **双通道事务 Outbox 与先落库后 ACK 的幂等 Inbox**：业务变更与 Outbox 事件同事务提交；`RabbitMQOutboxRelay` 基于 `FOR UPDATE SKIP LOCKED`、Publisher Confirms 与 `mandatory=True` 投递；`TransactionalInboxConsumer` 将 `(consumer, message_id)` 去重记录与业务处理置于同一本地事务，仅在 PG 提交成功后发送 `basic.ack`，载荷哈希冲突或毒丸消息自动转入持久化 `*.dlq` 并支持受控重放。
4. **零 Auth RPC 的抢购准入与跨服务库存守恒**：抢购热路径通过本地 Ed25519 公钥验签与单次 `redis-critical` `MGET` 完成鉴权（`0` 次内部 Auth HTTP 调用），释放数据库连接后执行 Lua 脚本完成资格、一人一单与配额预扣并写入 Redis Stream；`inventory-worker` 与 `order-worker` 通过事务 Outbox/Inbox 异步落单，满足六项跨库库存守恒等式（`diff = 0`）。
5. **内建通信治理与全链路追踪**：内部 HTTPX 客户端集成 `X-Internal-*` HMAC-SHA256 双向签名、分阶段超时预算、安全重试、三态熔断器（`4xx` 业务拒绝免疫）与并发隔舱；W3C `traceparent` 与 OpenTelemetry `FOLLOWS_FROM` Span Link 贯穿 HTTP、Outbox、RabbitMQ 与 Redis Stream。

---

## 真实界面与可观测性预览

以下截图均采自连接真实四服务后端、PostgreSQL、Redis、RabbitMQ、Grafana 与 Jaeger 的本地 Chromium 浏览器验收环境：

<details open>
<summary>书城首页、热门排行与商品详情</summary>

![BookTrade 微服务版桌面端首页](docs/reports/bt3/demo-browser/screenshots/bt3-demo-02-home-desktop.jpg)
![ZSet 热门图书排行榜](docs/reports/bt3/demo-browser/screenshots/bt3-demo-03-popular-rankings.jpg)
![卖家上架商品与读投影详情](docs/reports/bt3/demo-browser/screenshots/bt3-demo-06-seller-listing.jpg)

</details>

<details>
<summary>普通交易 Saga 202 恢复与支付结果</summary>

![库存服务超时下的 Saga 202 PROCESSING 轮询视图](docs/reports/bt3/demo-browser/screenshots/bt3-demo-08-saga-202-processing.jpg)
![普通订单模拟支付完成状态](docs/reports/bt3/demo-browser/screenshots/bt3-demo-07-ordinary-order-paid.jpg)

</details>

<details>
<summary>限时抢购异步轮询与跨服务落单支付</summary>

![限时抢购 HTTP 202 排队轮询状态](docs/reports/bt3/demo-browser/screenshots/bt3-demo-10-flash-202-polling.jpg)
![限时抢购跨服务落单并完成支付](docs/reports/bt3/demo-browser/screenshots/bt3-demo-12-flash-paid.jpg)

</details>

<details open>
<summary>Grafana 监控大盘与 Jaeger 跨服务分布式追踪</summary>

![Grafana 四服务十面板运维监控大盘](docs/reports/bt3/demo-browser/screenshots/bt3-demo-13-grafana-dashboard.jpg)
![Jaeger 抢购跨服务 6-Span 完整调用链](docs/reports/bt3/demo-browser/screenshots/bt3-demo-14-jaeger-traces.jpg)

</details>

---

## 性能实测与架构权衡摘要

以下数据来自同一台 Windows + WSL2（`Ubuntu-24.04`）宿主机上 **原单体基线（`47f063f`）** 与 **BT3 四服务架构** 的受控对照实验（每组预热后独立重复 `3` 次取中位数，完整分位数、波动区间、资源占用与原始 CSV 见 [正式性能报告](docs/performance/BT3-M6-PERFORMANCE.md)）：

| 实验维度 | 单体基线 (`47f063f`) | BT3 四服务微服务 | 核心结论与客观权衡 |
| --- | --- | --- | --- |
| **E1 默认部署混合读吞吐** | `76.25 RPS` (`p50 = 120ms`, `1× web`) | **`110.10 RPS`** (`p50 = 86ms`, `4× APIs` OTel ON) | 默认部署包含 4 个独立进程，不能直接等价为单进程效率提升 |
| **E1 等算力预算（`4× 进程`, `640 MiB`, OTel OFF）** | **`226.58 RPS`** (`p50 = 22ms`) | `151.90 RPS` (`p50 = 59ms`) | **单体快 `+49.2%`**：同构副本可均摊任意路由流量，微服务受静态领域划分制约 |
| **E2 详情热缓存 / 缓存宕机有界回源** | 热缓存 `258.05 RPS` / 宕机 `82.25 RPS` | 热缓存 **`262.12 RPS`** / 宕机 **`83.26 RPS`** | 两套架构在 `redis-cache` 停机时均保持 `0%` `5xx` 错误率与有界 PG 连接 |
| **E3 持续普通下单 + 查询 + 支付** | **`25.47` 已支付单/s** (`p50 = 150ms`) | `7.13` 已支付单/s (`p50 = 360ms`) | **本地单库事务吞吐为跨服务 Saga 的 `3.57×`**；Saga 换取四库解耦与 `202` 超时自愈 |
| **E4 持续抢购（`300` 买家 / `300` 配额）** | `32.41` `202/s` · **`28.20` PG 落单/s** | **`42.95` `202/s`** (`+32.5%`) · `17.55` PG 落单/s | BT3 准入更快且 `0` Auth RPC；跨服务 MQ 落单链路较单库直写延迟更高 |
| **E5 读热点定向扩容（`catalog-api 1 -> 2`）** | `web 1->2`: `127.74 -> 242.17 RPS` | **`catalog-api=2` 仅扩单服务**: `117.92 -> 213.24 RPS` (**`+80.8%`**) | 仅增加 `1` 个轻量 `catalog-api`（`~86 MiB`）即可消除读瓶颈；全量 `2×` 在单机反而争用 CPU |
| **E6 故障隔离（`catalog-api` 停机 / `rabbitmq` 停机）** | `web` 停机全站 `0%` 可用 | `catalog-api` 停机时市场/订单/建单 **`100%` 可用**；`rabbitmq` 停机时支付 Pivot **`100%` 成功** | 微服务显著缩小故障爆炸半径，异步积压在 Broker 恢复后自动排空且 `0` 丢单 |

此外，在真实 PostgreSQL / Redis / RabbitMQ 环境下完成了 **10,000 次有效抢购请求争抢 100 件配额** 验收（精确 `100` 张有效订单、`0` 超卖、`0` 重复买家落单、六项守恒差值全 `0`），四服务核心业务代码原生 `CTracer`（`greenlet + thread`）行覆盖率实测为 **`81%`**（去除已清理退役桩代码后 `5,576 / 6,883 = 81.01%`）。

---

## 项目目录结构

```text
.
├── libs/bt_common/             # 四服务共享基础设施库（Ed25519 验签、HMAC 内部认证、HTTPX 治理、Outbox/Inbox、OTel）
├── services/                   # 四个独立微服务（各自含 app/routes/schemas/service/models/worker/Dockerfile/migrations）
│   ├── auth/                   #   账户、Ed25519 签发、安全状态同步与 Celery 邮件 Worker（auth_db）
│   ├── catalog/                #   书目、多级缓存、ZSet 热榜、UV 统计、书评、标签、收藏与删除屏障（catalog_db）
│   ├── inventory/              #   二手商品、版本化读投影、库存预留账本、Lua+Stream 抢购准入与对账 CLI（inventory_db）
│   └── order/                  #   Persist-First Saga、Payment Pivot、取消/超时裁决、跨服务落单与对账 CLI（order_db）
├── deploy/
│   ├── bt3/                    # 四服务 Compose 编排、独立演示栈、Nginx 动态网关、PostgreSQL 多库初始化、RabbitMQ 与可观测性配置
│   ├── monitoring/             # 原单体 Prometheus / Grafana 配置
│   └── nginx/                  # 原单体 Nginx 配置
├── frontend/                   # Vue 3 + TypeScript 前端应用、OpenAPI 类型契约、Vitest 单测与 Playwright E2E
├── src/                        # 保留的原模块化单体后端源码（兼容原单体演示与对照基线）
├── migrations/                 # 原单体 Alembic 迁移链
├── scripts/                    # 微服务栈管理（bt3_stack.py）、独立演示栈与只读快照迁移（bt3_demo.py / bt3_migrate_demo.py）、发布门禁脚本
├── tests/                      # 后端自动化测试集
│   ├── bt3/                    #   四服务单元、契约、真实中间件集成、万级并发抢购与 8 场景故障演练测试
│   ├── release/                #   无数据库发布配置、文档链接与敏感信息扫描测试
│   └── test_*.py               #   单体基线业务与压测契约测试
├── benchmarks/                 # Locust 压测脚本、E1–E6 正式对照矩阵驱动（bt3_matrix.py）与负载契约
└── docs/
    ├── architecture/           # 项目完整中文技术流程文档（PROJECT_FLOW_ZH.md）
    ├── operations/             # 部署运维、演示环境、缓存、抢购与可观测性手册
    ├── performance/            # BT3 正式性能对照报告（BT3-M6-PERFORMANCE.md）与原始 CSV/JSON 证据
    └── reports/bt3/            # 服务所有权冻结契约（BT3-M0-T2）与最终验收报告（BT3-M6-FINAL-ACCEPTANCE.md）
```

---

## 快速启动

### 环境要求

- **操作系统**：Linux，或 Windows 10/11 + WSL2（推荐 `Ubuntu-24.04` 并在 WSL 内运行 Docker Engine，无需安装 Docker Desktop）
- **运行时**：Docker Engine 26+ & Docker Compose v2、Python 3.11（Conda 环境 `booktrade`）、Node.js 22+

### 方式一：启动四服务微服务栈（通用新环境）

`scripts/bt3_stack.py` 会自动在 WSL 私有目录生成 `0600` 权限环境变量（`/home/panda/.booktrade-bt3.env`）与 Ed25519 密钥对（`/home/panda/.booktrade-bt3-keys/`），绝不写入代码仓库或覆盖已有密钥：

```powershell
# 1. 初始化私有密钥并校验 Compose 配置
conda run -n booktrade python scripts/bt3_stack.py config

# 2. 按序构建镜像并启动 13 个核心容器（Nginx 网关监听 127.0.0.1:18180）
conda run -n booktrade python scripts/bt3_stack.py build
conda run -n booktrade python scripts/bt3_stack.py up

# 3. 检查网关与四个独立微服务的就绪状态
curl.exe --fail http://127.0.0.1:18180/health/ready
curl.exe --fail http://127.0.0.1:18180/health/services/auth/ready
curl.exe --fail http://127.0.0.1:18180/health/services/catalog/ready
curl.exe --fail http://127.0.0.1:18180/health/services/inventory/ready
curl.exe --fail http://127.0.0.1:18180/health/services/order/ready

# 4. （可选）按需启动 OpenTelemetry + Jaeger + Prometheus + Grafana 可观测性组件
conda run -n booktrade python scripts/bt3_stack.py --profile observability up
```

启动前端开发服务器连接微服务网关：

```powershell
npm.cmd --prefix frontend ci
$env:BACKEND_URL = 'http://127.0.0.1:18180'
npm.cmd --prefix frontend run dev -- --port 5182
```

访问地址：
- **Web 界面**：`http://127.0.0.1:5182/`
- **各服务 OpenAPI**：`/api/v1/auth/docs`、`/api/v1/books/docs`、`/api/v1/listings/docs`、`/api/v1/orders/docs`（经 `http://127.0.0.1:18180`）
- **Jaeger UI**（启用 `observability` 时）：`http://127.0.0.1:16686`
- **Prometheus / Grafana**（启用 `observability` 时）：`http://127.0.0.1:19090` / `http://127.0.0.1:13000`

停止服务并保留数据卷：

```powershell
conda run -n booktrade python scripts/bt3_stack.py --profile observability stop
```

### 方式二：启动独立微服务演示环境（含 300 本书迁移数据）

在已包含单体 `booktrade_demo` 数据的本机环境中，可通过只读快照将 300 本图书、600 条商品、50 个账号与历史订单无损迁移至独立微服务演示栈（端口 `127.0.0.1:5182`，原单体演示库保持只读零改动）：

```powershell
# 构建前端静态产物并启动独立微服务演示栈
npm.cmd --prefix frontend run build
conda run -n booktrade python scripts/bt3_demo.py up
conda run -n booktrade python scripts/bt3_demo.py migrate     # 只读快照幂等迁移 + 五维对账
conda run -n booktrade python scripts/bt3_demo.py status

# 仅在隔离演示栈按需开启 / 关闭限时抢购演示开关
conda run -n booktrade python scripts/bt3_demo.py flash-on
conda run -n booktrade python scripts/bt3_demo.py flash-off

# 执行跨服务读投影与库存/Saga 对账，以及安全停止演示栈
conda run -n booktrade python scripts/bt3_demo.py reconcile
conda run -n booktrade python scripts/bt3_demo.py stop
```

原单体版本启动方式完整保留（`compose.yml` 与 `scripts/demo.ps1`），详见 [部署与运维手册](docs/operations/deployment.md) 与 [本地演示手册](docs/operations/demo.md)。

---

## 测试命令与详细文档

```powershell
# 1. 代码规范、发布契约与全历史敏感信息扫描（无需启动数据库）
conda run -n booktrade ruff check libs services benchmarks scripts tests/bt3
conda run -n booktrade python scripts/validate_release.py
conda run -n booktrade python -m unittest discover -s tests/release -v
conda run -n booktrade python scripts/release_check.py --history

# 2. 四服务离线 Alembic SQL 迁移链与无外部依赖契约单测
conda run -n booktrade pytest tests/bt3/test_bt_common.py tests/bt3/test_m2_t1_messaging.py tests/bt3/test_m5_t1_governance_and_resources.py tests/bt3/test_m5_t2_observability.py tests/test_load_contracts.py -k "not live"

# 3. 真实 PostgreSQL + Redis + RabbitMQ 全量微服务回归（需先执行 bt3_stack.py up）
conda run -n booktrade pytest tests/bt3 -v

# 4. 前端类型检查、Lint、Vitest 单测与生产构建
npm.cmd --prefix frontend run typecheck
npm.cmd --prefix frontend run lint
npm.cmd --prefix frontend test
npm.cmd --prefix frontend run build
```

### 文档导航

- **[项目技术流程文档（`PROJECT_FLOW_ZH.md`）](docs/architecture/PROJECT_FLOW_ZH.md)**：基于最终源码逐条解析启动依赖、Nginx 路由、八大核心业务全链路状态流转与技术栈职责边界。
- **[部署与运维手册（`deployment.md`）](docs/operations/deployment.md)**：微服务与单体双栈部署、扩缩容、对账重放、监控启用与故障恢复操作指南。
- **[正式性能对照报告（`BT3-M6-PERFORMANCE.md`）](docs/performance/BT3-M6-PERFORMANCE.md)**：单体 `47f063f` 与 BT3 微服务 E1–E6 完整实验设计、中位数/区间指标与架构权衡分析（附 [历史单体压测报告](docs/performance/BT2-M5.md)）。
- **[服务所有权与交易契约（`BT3-M0-T2`）](docs/reports/bt3/BT3-M0-T2-ownership-and-contract-freeze.md)**：四服务数据库边界、消息信封规范、Saga 状态机与资源预算冻结契约。
- **[最终验收报告（`BT3-M6-FINAL-ACCEPTANCE.md`）](docs/reports/bt3/BT3-M6-FINAL-ACCEPTANCE.md)**：194 项原单体测试覆盖映射、覆盖率明细、目录清理清单与全量验收记录（历史保留基线证据见 [单体最终验收 JSON](docs/demo-catalog/d5-acceptance.json)）。

---

## 已知限制与项目来源

- **已知限制**：
  - 支付为本地 HMAC 签名模拟支付，不对接真实第三方支付渠道；限时抢购写入口在默认部署下强制关闭。
  - 当前 Docker Compose 拓扑面向单宿主机验证，Nginx 网关、单实例 PostgreSQL 容器、RabbitMQ 与 `redis-critical` 仍为基础设施单点（SPOF），不等同于跨节点多活高可用集群。
  - Outbox / Inbox 与 Celery 提供**至少一次（At-Least-Once）投递 + 消费端幂等去重**，外部非事务副作用（如 SMTP 已投递但本地回执提交前进程崩溃）仍可能产生少量重复邮件。
- **项目来源**：本项目最初基于 [FastAPI Beyond CRUD 教程](https://jod35.github.io/fastapi-beyond-crud-docs/site/) 与 [jod35/fastapi-beyond-CRUD](https://github.com/jod35/fastapi-beyond-CRUD) 扩展演进，保留原始提交作者历史；二手书市场、并发交易与限时抢购、双通道 Outbox/Inbox、四服务拆分、Saga 状态机、全栈可观测性及 Vue 3 前端均为本项目独立设计与实现。
