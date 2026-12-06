# BookTrade · 分布式二手书交易与限时抢购系统

[![CI](https://github.com/leizz334/BookTrade/actions/workflows/ci.yml/badge.svg?branch=microservices)](https://github.com/leizz334/BookTrade/actions/workflows/ci.yml)

BookTrade 是一个基于 **FastAPI + Vue 3** 构建的二手书交易与高并发限时抢购系统。仓库 `main` 分支保留模块化单体基线，`microservices` 分支将其拆分为 **Auth、Catalog、Inventory、Order** 四个物理隔离数据库与独立演进的领域微服务，重点解决跨服务状态一致性、库存守恒、幂等容错与故障隔离。

**[快速启动](#快速启动) · [项目技术流程详解](docs/architecture/PROJECT_FLOW_ZH.md) · [部署与运维手册](docs/operations/deployment.md) · [性能对照报告](docs/performance/BENCHMARK_REPORT.md)**

> **安全边界**：支付为 HMAC 签名模拟支付；抢购写入与模拟支付默认关闭（`FLASH_SALE_TEST_MODE=false`、`FLASH_SALE_DEMO_MODE=false`），仅允许在隔离测试环境或显式开启的独立本地演示栈中使用。

---

## 系统架构

```mermaid
flowchart TB
  Browser["Vue 3 客户端"] --> Gateway["Nginx 1.28 网关<br/>动态 DNS / 限流 / 剥离伪造内部头"]

  Gateway -->|"/api/v1/auth/*"| AuthAPI["auth-api"]
  Gateway -->|"/api/v1/books|reviews|tags|favorites|analytics/*"| CatalogAPI["catalog-api"]
  Gateway -->|"/api/v1/listings/* & /api/v1/flash-sales/*"| InventoryAPI["inventory-api"]
  Gateway -->|"/api/v1/orders/* & /api/v1/flash-sales/orders/*"| OrderAPI["order-api"]

  AuthAPI --> AuthDB[("auth_db")]
  CatalogAPI --> CatalogDB[("catalog_db")]
  InventoryAPI --> InventoryDB[("inventory_db")]
  OrderAPI --> OrderDB[("order_db")]

  CatalogAPI <-->|"详情缓存 / ZSet 热榜 / HLL"| RedisCache[("redis-cache<br/>allkeys-lru")]
  AuthAPI & CatalogAPI & InventoryAPI & OrderAPI <-->|"鉴权状态 / Lua 账本 / Stream"| RedisCrit[("redis-critical<br/>noeviction + AOF")]

  OrderAPI -->|"HMAC 同步幂等预留 RPC"| InventoryAPI
  CatalogAPI -->|"三阶段删除屏障 RPC"| InventoryAPI
  AuthAPI -->|"个人贡献聚合 RPC"| CatalogAPI

  InventoryWorker["inventory-worker"] <-->|"XREADGROUP / XAUTOCLAIM"| RedisCrit
  AuthWorker["auth-worker"] & CatalogWorker["catalog-worker"] & InventoryWorker & OrderWorker["order-worker"] <-->|"Outbox / Inbox / DLQ"| MQ[["RabbitMQ 3.13"]]

  AuthAPI & CatalogAPI & InventoryAPI & OrderAPI & InventoryWorker & OrderWorker -.->|"W3C Trace / Metrics"| Obs["OTel Collector · Jaeger · Prometheus · Grafana"]
```

| 服务 | 独占数据库 | 核心职责 |
| --- | --- | --- |
| **Auth** (`services/auth`) | `auth_db` | 注册、邮箱验证、登录、Refresh 轮换、Ed25519 私钥签发、`security_version` 即时吊销与 Celery 邮件投递 |
| **Catalog** (`services/catalog`) | `catalog_db` | 书目检索、Lua 租约防击穿缓存、ZSet 日/周热榜、HyperLogLog 日 UV、收藏夹、书评与书目三阶段删除屏障 |
| **Inventory** (`services/inventory`) | `inventory_db` | 二手商品管理、版本化书目/卖家读投影、幂等库存预留账本、抢购 Lua 原子准入与 Stream 消费、库存守恒对账 |
| **Order** (`services/order`) | `order_db` | Persist-First Saga 下单与 `202` 超时自愈、单事务 Payment Pivot 支付、买家取消与过期扫描、跨服务抢购落单 |

---

## 核心业务与技术机制

- **零内部 RPC 的分布式鉴权**：`auth-api` 独占 Ed25519 私钥签发 Access JWT；下游服务使用只读公钥本地验签，并通过单次 `redis-critical` 四键 `MGET` 校验会话吊销与 `security_version`（Redis 不可达时严格 `503` Fail-Closed，抢购热路径 `0` 次 Auth HTTP 调用）。
- **读投影解耦与三阶段删除屏障**：`inventory_db` 消费 `book.upserted.v1` / `user.upserted.v1` 维护单调递增版本投影，单库 SQL 完成商品市场检索；删书通过 `DELETING` 意图持久化 + `book_catalog_projection` 行锁屏障阻止并发产生孤儿商品。
- **Persist-First Saga 与 Payment Pivot**：
  - **普通下单**：先提交 `saga_operations(IN_FLIGHT)` 释放 DB 锁，再调用同步幂等预留 RPC；遇超时不盲目发补偿，返回 `202 Accepted` 由 `order-worker` 先 `GET` 探活再晋升或写入取消墓碑（Cancel Tombstone）拦截迟到请求。
  - **支付确认**：单事务锁定订单、幂等写入 `order_payments`、置为 `PAID` 并写入 `inventory.commit_reservation.v1` Outbox，Broker 短暂中断不阻塞支付成功。
- **高并发限时抢购闭环**：入口归还数据库连接后执行 `admit.lua` 原子完成资格校验、一人一单与配额扣减并写入 Redis Stream（区分 `PREPARING 503` 与 `QUEUED 202`）；`inventory-worker` 与 `order-worker` 经事务 Outbox / 幂等 Inbox 异步建单，满足六项跨库库存守恒等式（`diff = 0`）。
- **服务治理与全链路可观测性**：内部 HTTPX 客户端内置 `X-Internal-*` HMAC 签名、超时预算、幂等重试、三态熔断（`4xx` 业务拒绝免疫）与并发隔舱；W3C `traceparent` 与 OpenTelemetry `FOLLOWS_FROM` Span Link 串联 HTTP、RabbitMQ 与 Redis Stream。

---

## 技术栈

| 类别 | 技术选型 |
| --- | --- |
| **后端与通信** | Python 3.11、FastAPI、Pydantic v2、SQLModel / SQLAlchemy 2.0 Async、`asyncpg`、Alembic、HTTPX |
| **存储与消息** | PostgreSQL 16（四库四角色物理隔离）、Redis 7（`redis-cache` + `redis-critical` 双实例）、RabbitMQ 3.13、Celery |
| **前端与网关** | Vue 3、TypeScript、Vite、Pinia、PrimeVue、Tailwind CSS、Nginx 1.28 |
| **观测与测试** | OpenTelemetry、Jaeger、Prometheus、Grafana、Pytest、Vitest、Playwright、Locust、Ruff |

---

## 界面与监控实证预览

<details open>
<summary>书城首页、热门排行与商品市场</summary>

![桌面端书城首页](docs/screenshots/01-home-desktop.jpg)
![ZSet 热门图书排行榜](docs/screenshots/02-popular-rankings.jpg)
![卖家商品详情与读投影](docs/screenshots/04-seller-listing.jpg)

</details>

<details>
<summary>Saga 202 超时恢复、限时抢购轮询与模拟支付</summary>

![Saga 202 PROCESSING 轮询恢复](docs/screenshots/05-saga-202-processing.jpg)
![普通订单已支付状态](docs/screenshots/06-ordinary-order-paid.jpg)
![限时抢购 202 排队轮询](docs/screenshots/07-flash-202-polling.jpg)
![限时抢购跨服务落单并支付](docs/screenshots/08-flash-order-paid.jpg)

</details>

<details open>
<summary>Grafana 十面板运维监控与 Jaeger 跨服务追踪</summary>

![Grafana 四服务运维监控大盘](docs/screenshots/09-grafana-dashboard.jpg)
![Jaeger 抢购跨服务 6-Span 追踪](docs/screenshots/10-jaeger-traces.jpg)

</details>

---

## 单体 vs 微服务性能对照

同一 WSL2 宿主机受控对照实验（每组预热后独立重复 3 次取中位数，完整分位数、资源开销与原始 JSON 见 [性能对照报告](docs/performance/BENCHMARK_REPORT.md) 与 [matrix-summary.json](docs/performance/raw/matrix-summary.json)）：

| 对照场景 | 单体基线 (`47f063f`) | 四服务微服务 (`microservices`) | 关键结论 |
| --- | --- | --- | --- |
| **E1 默认部署混合读** | `76.25 RPS` (`p50=120ms`, `1×web`) | **`110.10 RPS`** (`p50=86ms`, `4×API` OTel ON) | 默认拓扑含 4 个独立进程 |
| **E1 等算力（`4×进程 / 640MiB`, OTel OFF）** | **`226.58 RPS`** (`p50=22ms`) | `151.90 RPS` (`p50=59ms`) | 单体同构副本池化优势 `+49.2%`；微服务受领域流量偏斜制约 |
| **E2 热缓存命中 / 缓存停机保护** | `258.05 RPS` / 停机 `82.25 RPS` | **`262.12 RPS`** / 停机 **`83.26 RPS`** | `redis-cache` 停机时两侧均保持 `0%` `5xx` 错误率 |
| **E3 持续普通建单 + 查询 + 支付** | **`25.47` 已支付单/s** (`p50=150ms`) | `7.13` 已支付单/s (`p50=360ms`) | 单库本地事务吞吐为跨库 Saga 的 `3.57×`；Saga 换取独立库边界与 `202` 自愈 |
| **E4 持续抢购（`300` 买家 / `300` 配额）** | `32.41` `202/s` · **`28.20` 落单/s** | **`42.95` `202/s`** (`+32.5%`) · `17.55` 落单/s | 微服务入口准入更快且 `0` Auth RPC；跨服务 MQ 落单链路较单库直写更长 |
| **E5 读热点扩容（仅 `catalog-api=2`）** | `web 1->2`: `127.74 -> 242.17 RPS` | **`catalog-api 1->2`**: `117.92 -> 213.24 RPS` (**`+80.8%`**) | 仅扩单个热点服务（`~86 MiB`）即可消除读瓶颈 |
| **E6 故障隔离（`catalog` / `rabbitmq` 停机）** | `web` 停机全站 `0%` 可用 | `catalog` 停机时市场/建单 **`100%` 可用**；`rabbitmq` 停机时支付 **`100%` 成功** | 显著缩小故障爆炸半径，Broker 恢复后自动排空零丢单 |

- **并发正确性与覆盖率**：**10,000 次有效抢购请求争抢 100 配额** 实测精确生成 `100` 张有效订单、`0` 超卖、`0` 重复买家落单；四服务 + `libs/bt_common` 核心业务代码行覆盖率为 **`81.01%`**（[bt3-core-coverage.json](docs/evidence/bt3-core-coverage.json)）。

---

## 快速启动

**环境要求**：Linux 或 Windows + WSL2（Docker Engine + Compose v2）、Python 3.11（Conda 环境 `booktrade`）、Node.js 22+。

### 1. 标准四服务栈启动（`127.0.0.1:18180`）

```powershell
# 自动生成 WSL 私有密钥与环境配置（0600，不入库），构建并启动 13 个核心容器
conda run -n booktrade python scripts/bt3_stack.py build
conda run -n booktrade python scripts/bt3_stack.py up
curl.exe --fail http://127.0.0.1:18180/health/ready

# （可选）按需启动 OTel + Jaeger(:16686) + Prometheus(:19090) + Grafana(:13000)
conda run -n booktrade python scripts/bt3_stack.py --profile observability up

# 启动前端开发服务器（访问 http://127.0.0.1:5182）
npm.cmd --prefix frontend ci
$env:BACKEND_URL = 'http://127.0.0.1:18180'
npm.cmd --prefix frontend run dev -- --port 5182

# 停止并保留数据卷
conda run -n booktrade python scripts/bt3_stack.py --profile observability stop
```

### 2. 独立演示环境启动（含 300 本书只读快照迁移，`127.0.0.1:5182`）

```powershell
npm.cmd --prefix frontend run build
conda run -n booktrade python scripts/bt3_demo.py up
conda run -n booktrade python scripts/bt3_demo.py migrate    # 只读快照幂等迁移 + 五维对账
conda run -n booktrade python scripts/bt3_demo.py flash-on   # 仅在隔离演示栈按需开启抢购
conda run -n booktrade python scripts/bt3_demo.py flash-off
conda run -n booktrade python scripts/bt3_demo.py stop
```

### 3. 回归验证命令

```powershell
conda run -n booktrade ruff check libs services benchmarks scripts tests/bt3
conda run -n booktrade python scripts/validate_release.py
conda run -n booktrade python scripts/release_check.py --history
conda run -n booktrade pytest tests/bt3 -v
npm.cmd --prefix frontend test
npm.cmd --prefix frontend run build
```

---

## 目录结构与说明

```text
├── libs/bt_common/         # 共享鉴权、HMAC 内部签名、HTTPX 熔断隔舱、Outbox/Inbox、OTel 追踪
├── services/               # auth / catalog / inventory / order 四个独立微服务与 Alembic 迁移
├── deploy/bt3/             # 四服务 Compose、演示栈 Overlay、Nginx 动态网关、PG 四库初始化、可观测性配置
├── frontend/               # Vue 3 + TypeScript 前端源码、Vitest 单测与 Playwright E2E
├── src/ & migrations/      # 保留的模块化单体对照基线
├── scripts/                # 微服务栈/演示管理、只读快照迁移与发布安全门禁脚本
├── tests/                  # 四服务集成/并发/故障测试（bt3/）、发布检查（release/）与基线单测
├── benchmarks/             # Locust 负载脚本与 E1–E6 正式对照矩阵驱动（bt3_matrix.py）
└── docs/                   # 架构流程详解（architecture/）、运维手册（operations/）、性能与验收证据
```

**已知限制与来源**：当前 Compose 拓扑面向单宿主机验证，网关、单实例 PostgreSQL、RabbitMQ 与 `redis-critical` 仍为单点；Outbox/Inbox 提供至少一次投递与消费端幂等，SMTP 等外部非事务副作用在极端崩溃下仍可能重复发送。项目最初基于 [FastAPI Beyond CRUD](https://github.com/jod35/fastapi-beyond-CRUD) 演进，市场交易、限时抢购、四服务架构、Saga 结算、可观测性与 Vue 3 前端均为独立设计与实现。
