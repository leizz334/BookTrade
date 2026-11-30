# BookTrade · 二手书交易与限时抢购

BookTrade 是一个 FastAPI + Vue 的二手书交易项目。它把书目、卖家商品、库存、订单和消息处理做成一个可运行、可验收的模块化单体，重点不是 CRUD 数量，而是并发下的库存守恒、订单幂等以及服务中断后的恢复。

**[本地演示运行手册](docs/operations/demo.md) · [中文验收报告](docs/BT2-ACCEPTANCE.md) · [性能对照与原始记录](docs/performance/BT2-M5.md) · [部署](docs/operations/deployment.md) · [故障演练](docs/operations/observability.md)**

## 已实现

- **交易**：书目、书评、标签、商品上架与库存调整；JWT 会话、角色/所有者授权；普通下单、幂等重放、模拟支付、取消和过期回收。
- **限时抢购**：普通库存与活动配额分离，Lua 预扣、Redis Stream 和 PostgreSQL 事务落单。Vue 支持倒计时、原操作持久化、退避轮询、结果查询及订单支付/取消。**抢购写入及浏览器模拟支付仅允许明确隔离的测试配置，或独立 opt-in 的 `booktrade_demo` 配置；默认关闭，不开放生产。**
- **可靠消息与读优化**：Outbox 支撑验证邮件和缓存失效；详情支持 Cache-Aside、随机 TTL、负缓存、Lua 回填令牌及有界回源。热门榜用 ZSet，收藏用 PG，日 UV 可选用 HLL。
- **部署与观测**：Compose 独立迁移入口，Nginx 双 API 副本，缓存 Redis 与关键 Redis 隔离；Celery Worker、独立 Beat、Dispatcher，隔离 Stream Consumer；Prometheus、Grafana 和跨 HTTP/消息的关联日志。

## 架构

```mermaid
flowchart LR
  Vue[Vue 浏览器] --> Nginx[Nginx]
  Nginx --> API1[FastAPI 副本 1]
  Nginx --> API2[FastAPI 副本 2]
  API1 --> PG[(PostgreSQL: 订单与库存)]
  API2 --> PG
  API1 --> Cache[(缓存 Redis)]
  API2 --> Cache
  API1 --> Critical[(关键 Redis: 认证 / Broker / Stream)]
  API2 --> Critical
  PG --> D[Outbox Dispatcher]
  D --> Critical
  B[Celery Beat] --> Critical
  Critical --> C[Celery Worker]
  C --> PG
  C --> Cache
  Critical --> S[Stream Consumer: 仅隔离测试]
  S --> PG
  Prom[Prometheus] -. 抓取各进程和共享状态 .-> API1
  Prom -.-> API2
  Grafana --> Prom
```

**普通下单**：认证买家提交商品、数量和 `Idempotency-Key` → PG 用唯一键判断重放，以条件更新预留普通库存 → 同一事务提交订单、明细和库存变更。付款确认、取消和到期处理竞争同一订单状态，库存只结算一次。

**异步抢购**：先从普通库存划拨活动配额 → Lua 检查代次、资格和库存，记录操作并入 Stream → HTTP `202` 只说明受理 → Consumer 提交 PG 订单和活动库存，再更新 Redis 和 ACK → Vue 查询到 PG 终态才显示成功。遇到 `UNKNOWN` 时保留原操作、代次和参数，不自动换键重买。

**Outbox 与缓存**：业务写入与事件一起提交；Dispatcher 短事务领取，Celery 处理并写回执，未完成项可以重试或重放。缓存写入使用领取时的令牌，变更提交后先删缓存和租约，Outbox 再兜底。HTTP、库存、消息和 Worker 实际消费由 Prometheus/Grafana 观测。详见 [抢购运维](docs/operations/flash-sales.md)、[缓存与发现](docs/operations/book-discovery.md)。

## 已有 300 本书的本地演示

当前演示前端与 API 同源地址为 **<http://127.0.0.1:5181/>**，抢购页面 **<http://127.0.0.1:5181/flash-sales>**。复用现有数据，不需要重新采集、初始化或删除数据卷。

```powershell
.\scripts\demo.ps1 Start        # 默认轻量：单 API，无监控、无 Stream
.\scripts\demo.ps1 FlashOn      # 精确隔离 booktrade_demo，启动真实 Stream Consumer
.\scripts\demo.ps1 FlashCheck   # PG/Redis 库存、重复订单和 Stream 静止点对账
.\scripts\demo.ps1 FlashOff     # 禁止新抢购，再停止 Stream；保留原订单/消息
.\scripts\demo.ps1 Stop         # 仅停止本项目，保留数据卷
```

活动页面展示真实书目/商品、原价/活动价、优惠、库存和中文生命周期；倒计时采用数据库时间。`202` 仅表示处理中，PG 落单后才展示成功。演示账号、私有密码读取命令、完整监控模式、启动停止及验收证据见 [演示运行手册](docs/operations/demo.md)。

## 本地启动

**前提**：Windows + WSL2 Docker Engine，Python 3.11（已有 `booktrade` 环境可复用），Node.js 22。以下 Compose 命令在 WSL 的固定仓库目录执行。先从 `.env.compose.example` 新建未跟踪的 `.env.compose.local`，填写独立的 URL 安全 `POSTGRES_PASSWORD`、随机 `JWT_SECRET`，如启用监控则设置 `GRAFANA_ADMIN_PASSWORD`。不要覆盖现有 `.env` 或提交密钥，保留 `FLASH_SALE_TEST_MODE=false`。

```bash
docker compose -p booktrade-local --env-file .env.compose.local --profile monitoring up --build --wait --scale web=2
curl --fail http://127.0.0.1:18080/health/ready
```

Compose 由 `migrate` 独立执行 Alembic，完成后启动应用。Nginx 默认 `18080`；OpenAPI `/api/v1/openapi.json`，Swagger `/api/v1/docs`。启用监控时，Prometheus `19090`、Grafana `13000` 均绑定回环。数据库和 Redis 端口不公开。完整配置、TLS 和重启步骤见 [部署文档](docs/operations/deployment.md)。

Windows PowerShell 启动 Vue（默认访问 `http://127.0.0.1:5181`）：

```powershell
npm.cmd --prefix frontend ci
$env:BACKEND_URL = 'http://127.0.0.1:18080'
npm.cmd --prefix frontend run dev -- --port 5181
```

仅停止该项目并保留数据：`docker compose -p booktrade-local --env-file .env.compose.local --profile monitoring stop`。不使用 `down -v`。若保留既有 Windows 测试代理，Compose 内部仍通过服务 DNS 通信；两套环境不要共用业务数据。

## 测试与性能复现

以下命令使用已有隔离 `.env.test`（PG `booktrade_test`、Redis DB 15、独立前缀；不指向开发库）。Playwright 驱动会启动临时 Vue/Uvicorn、创建测试数据并按本次范围清理。先安装本仓库前端依赖和 Chromium：`npm.cmd --prefix frontend exec -- playwright install chromium --only-shell`。

```bash
conda run -n booktrade python -m pip install -r requirements.txt
conda run -n booktrade python -m dotenv -f .env.test run -- python -m alembic upgrade head
conda run -n booktrade python -m dotenv -f .env.test run -- python -m pytest -q
npm --prefix frontend run build
npm --prefix frontend run lint
npm --prefix frontend run test
conda run -n booktrade python -m dotenv -f .env.test run -- python -m scripts.run_browser_qa
```

D5 演示收尾验收（2026-11-30）：后端 **182 passed**，前端 **38 passed**，原有 Playwright **6 passed**，真实演示栈另有 **9 项 Chromium 检查**；桌面/移动截图、并发与库存证据见 `docs/demo-catalog/`。本轮未重新测覆盖率，不能把历史覆盖率当成本次值。

M5 历史发布验收：后端 152 项、行覆盖率 81.00%；前端 22 项单测和 6 项真实浏览器用例通过。三轮匹配抢购实验中，Lua + Stream 将入口 QPS 从 50.87 提高到 67.46，但实际订单 TPS 从 35.40 降至 31.42，端到端更慢。详细读缓存、SQL、Outbox 和双实例对照见 [性能报告](docs/performance/BT2-M5.md)。这些是本机局部实验，不是生产容量或 SLA。

## 交付边界与来源

- 不接真实支付，不开放生产抢购；单 Nginx、PG 和关键 Redis 仍是单点。SMTP 接受邮件后、回执提交前中断可能导致重复邮件；Redis 灾难性丢失时，尚无 PG 终态的受理可能为 `UNKNOWN`。
- Worker 守护针对已验证的 Broker 重启后不消费问题，自动重启有上限；普通网络抖动和长期积压需告警和人工调查。独立监控历史可用于区分入口失败、消息停滞与订单提交。
- 基于 [FastAPI Beyond CRUD 课程](https://jod35.github.io/fastapi-beyond-crud-docs/site/)及其[原始代码仓库](https://github.com/jod35/fastapi-beyond-CRUD)扩展；新增的并发交易、Outbox、缓存、抢购、部署、监控与 Vue 联调是本项目交付内容。当前 Git 工作树没有独立 `LICENSE` 文件；OpenAPI 的历史 MIT 字段不等于再分发授权，发布前需复核上游代码及素材许可。
