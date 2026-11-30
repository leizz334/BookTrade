# BookTrade · 二手书交易与限时抢购

BookTrade 是一个 **FastAPI + Vue 3** 的二手书交易项目，覆盖书目发现、卖家商品、库存、订单和异步消息。后端采用模块化单体，重点解决并发交易中的**库存守恒、操作幂等、消息可靠交付与故障恢复**，而不是堆叠 CRUD 接口。

[![CI](https://github.com/leizz334/fastapi-beyond-CRUD/actions/workflows/ci.yml/badge.svg)](https://github.com/leizz334/fastapi-beyond-CRUD/actions/workflows/ci.yml)

**[快速启动](#快速启动) · [本地演示手册](docs/operations/demo.md) · [验收证据](docs/demo-catalog/d5-acceptance.json) · [性能实测](docs/performance/BT2-M5.md) · [部署运维](docs/operations/deployment.md)**

> 支付为模拟支付；抢购写入和浏览器模拟支付仅在明确隔离的测试环境或独立 opt-in 的 `booktrade_demo` 环境开放。**两个抢购开关默认均为 `false`，不开放生产抢购。**

## 核心功能

- **书目与社区**：书名、作者、ISBN、分类检索，书目详情、书评、标签、收藏及热门榜；未知页数和不完整出版日期如实保留。
- **二手书交易**：卖家上架、品相与价格、库存调整；JWT 登录、角色与所有者授权；买家下单、幂等重放、模拟支付、取消和过期回收。
- **限时抢购**：独立活动配额、服务端时间倒计时、一人一单、异步受理与结果查询；刷新后恢复原操作，不把 HTTP `202` 当成落单成功。
- **可靠消息与缓存**：事务 Outbox、Celery 重试和消费回执；Cache-Aside、随机 TTL、负缓存、Lua 回填租约、有界回源；ZSet 热榜与可选 HLL 日 UV。
- **部署与观测**：独立 Alembic 迁移、Nginx/API 副本、缓存与关键 Redis 隔离；Prometheus、Grafana、关联日志和实际 Worker 消费探针。

## 页面预览

以下均为本项目连接真实本地 API 的 Chromium 截图，不是设计稿。数据是明确标记的本地演示数据；抢购时间和库存会随操作变化，截图不代表当前活动仍开放。

<details open>
<summary>首页</summary>

![BookTrade 首页：书目发现与在售商品](docs/demo-catalog/screenshots/01-home.jpg)

</details>
<details>
<summary>图书商城与商品详情</summary>

![图书检索与分类列表](docs/demo-catalog/screenshots/02-catalog.jpg)
![二手商品详情：价格、品相、卖家与真实库存](docs/demo-catalog/screenshots/06-listing.jpg)

</details>
<details>
<summary>限时抢购</summary>

![限时抢购列表：倒计时、活动价与库存](docs/demo-catalog/screenshots/flash-01-desktop-list.jpg)

</details>
<details>
<summary>订单与模拟支付结果</summary>

![真实演示订单的已支付状态](docs/demo-catalog/screenshots/flash-07-pay.jpg)

</details>

## 技术栈

| 层次 | 技术 |
|---|---|
| API 与校验 | Python 3.11、FastAPI、Pydantic、JWT |
| 数据与迁移 | PostgreSQL 16、SQLModel / SQLAlchemy、asyncpg、Alembic |
| 缓存与异步 | Redis 7、Lua、Redis Streams、Celery / Kombu、事务 Outbox |
| Web | Vue 3、TypeScript、Vite、Pinia、Vue Router、PrimeVue、Tailwind CSS |
| 部署与观测 | Docker Compose、Nginx、Prometheus、Grafana |
| 质量验证 | Pytest、Vitest、Playwright、Ruff、ESLint、Locust、GitHub Actions |

Python 直接依赖固定版本；前端通过 `package-lock.json` 和 `npm ci` 安装。当前依赖是已验收组合，不声称已完成所有第三方依赖漏洞的审计。

## 系统架构

```mermaid
flowchart LR
  Vue["Vue 浏览器"] --> Nginx["Nginx"]
  Nginx --> API1["FastAPI 副本 1"]
  Nginx --> API2["FastAPI 副本 2"]
  API1 --> PG[("PostgreSQL：订单 / 库存 / Outbox")]
  API2 --> PG
  API1 --> Cache[("缓存 Redis")]
  API2 --> Cache
  API1 --> Critical[("关键 Redis：认证 / Broker / Stream")]
  API2 --> Critical
  PG --> Dispatcher["Outbox Dispatcher"]
  Dispatcher --> Critical
  Beat["Celery Beat"] --> Critical
  Critical --> Worker["Celery Worker"]
  Worker --> PG
  Worker --> Cache
  Critical --> Stream["Stream Consumer：仅隔离测试 / 演示"]
  Stream --> PG
  Prom["Prometheus"] -. "抓取指标" .-> API1
  Prom -.-> API2
  Prom -.-> Worker
  Prom -.-> Observer["共享依赖 Observer"]
  Grafana["Grafana"] --> Prom
```

上图是支持双 API 和监控的部署拓扑；本地默认演示仅启动单 API，关闭 Stream 与监控，减少资源占用。

### 交易流程与一致性

**普通下单**：JWT 认证买家提交商品、数量和 `Idempotency-Key` → PostgreSQL 唯一约束识别重放 → 条件更新预留库存 → 同一事务提交订单、明细和库存。支付、取消及过期任务竞争订单状态，库存只结算一次；同键不同参数不能被当成同一操作。

**异步抢购**：普通库存划拨活动配额 → Lua 校验资格、活动代次及库存并写入 Stream → HTTP `202` 仅表示受理 → Consumer 在 PG 事务中落单并更新活动库存 → 更新 Redis 结果并 ACK。浏览器以 PG 终态为准；`UNKNOWN` 必须沿用原键、代次和参数核实，不能换键盲目重买。

**可靠消息**：业务写入与 Outbox 事件一起提交 → Dispatcher 用短事务领取 → Celery 处理并写回执 → 未完成事件按租约和重试策略恢复。这是可重试的至少一次处理，不承诺所有外部副作用恰好一次。

**缓存治理**：详情缓存使用随机 TTL 和负缓存，Lua 租约控制回填；事务提交后删除缓存和租约，Outbox 兜底失效。缓存 Redis 不可用时，应用侧并发预算和 PG 超时约束回源；关键 Redis 不可用时认证保持拒绝。详见 [缓存设计](docs/operations/book-discovery.md)、[抢购恢复契约](docs/operations/flash-sales.md) 和 [故障运维](docs/operations/observability.md)。

## 快速启动

### 方式一：通用 Compose + Vue

适用于新环境。需要 Docker Engine / Compose、Python 3.11（本机复用 Conda `booktrade`）、Node.js 22；Windows 使用 WSL2 内 Docker Engine，无需 Docker Desktop。

1. 在仓库根目录，从 `.env.compose.example` **新建**未跟踪的 `.env.compose.local`，设置独立的 URL 安全 `POSTGRES_PASSWORD` 和随机 `JWT_SECRET`；不覆盖任何已有 `.env`。两个抢购开关保持 `false`。
2. 在 WSL / Linux 的仓库目录启动后端：

```bash
docker compose -p booktrade-local --env-file .env.compose.local up --build --wait
curl --fail http://127.0.0.1:18080/health/ready
```

迁移由一次性的 `migrate` 服务执行。Swagger：`http://127.0.0.1:18080/api/v1/docs`；OpenAPI：`/api/v1/openapi.json`。PostgreSQL 与 Redis 不公开宿主机端口。可选 `--scale web=2`；监控需先设置 `GRAFANA_ADMIN_PASSWORD`，再加 `--profile monitoring`，详见 [部署手册](docs/operations/deployment.md)。

3. 在另一个终端启动 Vue。Windows PowerShell：

```powershell
npm.cmd --prefix frontend ci
$env:BACKEND_URL = 'http://127.0.0.1:18080'
npm.cmd --prefix frontend run dev -- --port 5181
```

Linux 将 `npm.cmd` 改为 `npm`，用 `export BACKEND_URL=http://127.0.0.1:18080`。浏览器访问 `http://127.0.0.1:5181/`。此方式使用新项目的数据卷，**不自动包含保留的 300 本书演示库**。SMTP 默认不投递真实邮件，需由操作员单独配置。

停止 Vue：在启动它的终端按 `Ctrl+C`。停止此 Compose 项目并保留数据：

```bash
docker compose -p booktrade-local --env-file .env.compose.local --profile monitoring stop
```

### 方式二：恢复本机保留的完整演示

仅适用于已经部署过演示的固定 Worktree，依赖本机保留的私有配置和数据卷；不是任意新机器可直接运行的安装器。前端静态文件由 Nginx 提供，不另开 Vite。

```powershell
# 若本轮交付已禁用自动启动任务，先重新启用，再启动。
Enable-ScheduledTask -TaskName 'BookTrade-Demo'
.\scripts\demo.ps1 Start
.\scripts\demo.ps1 Status
# 可选：仅在隔离的 booktrade_demo 环境启用真实抢购演示。
.\scripts\demo.ps1 FlashOn
.\scripts\demo.ps1 FlashCheck
.\scripts\demo.ps1 FlashOff
# 完整退出且禁止下次登录自动重启：
Disable-ScheduledTask -TaskName 'BookTrade-Demo'
.\scripts\demo.ps1 Stop
```

地址同为 `http://127.0.0.1:5181/`。已保留 300 本书、600 个商品、50 个模拟账号及 10 个活动；密码不进入仓库。**不要为查看演示重新采集或初始化数据库。** 如确需手动导入已有快照，仅在该专用环境按 [演示手册](docs/operations/demo.md) 执行 `bash scripts/demo.sh seed`；此命令仅补缺失行，不覆盖既有业务数据。查看计数使用 `bash scripts/demo.sh check`。操作前核对目标数据库，不使用开发库或生产库。

### 本机 Python 配置

需要直接运行 API / 测试工具时：`conda run -n booktrade python -m pip install -r requirements-dev.txt`。从 `.env.example` 新建私有配置并填写实际端点及随机密钥；本项目测试使用独立 `.env.test`，其地址与角色由测试门禁严格校验。不要把测试配置复制到生产，或将真实账号密码写入示例文件。

## 测试与性能

### 已验收的基线

以下结果来自 **2026-11-30 的实际本地验收**，不是本次文档发布重新跑出的结果：

| 范围 | 结果 | 可复核证据 |
|---|---|---|
| 后端全量，隔离真实 PostgreSQL / Redis | 182 passed，0 failed，0 skipped | [JUnit XML](docs/demo-catalog/d5-backend-regression.xml) |
| 前端 Vitest | 38 passed；类型 / lint / build 通过 | [最终验收记录](docs/demo-catalog/d5-acceptance.json) |
| 原有 Playwright E2E | 6 passed | [浏览器摘要](docs/demo-catalog/flash-playwright-summary.json) |
| 真实演示栈 Chromium | 9 项检查通过，含桌面 / 移动与支付 / 取消 | [验收详情](docs/demo-catalog/flash-browser-acceptance.json) |
| 库存与消息对账 | PG / Redis 库存差、重复买家订单、Stream pending / lag 均为 0 | [对账记录](docs/demo-catalog/flash-reconciliation.json) |

独立正确性测试包含 **10,000 个请求、100 件配额**，不是“10,000 并发”。M5 历史行覆盖率为 81.00%；300 本书演示扩展后没有重新测覆盖率，不将旧值当作最新版覆盖率。

### Locust 对照实验

同一台 Windows / WSL2、真实 PG / Redis；三次独立实验取中位数。抢购组每轮 1,000 个买家、24 个在途客户端、100 件配额；两条路径均落 100 单、900 次售罄，对账为 0。

| 场景 | 同步 / 直读 | 异步 / 缓存 | 解释 |
|---|---:|---:|---|
| 详情读取 RPS | PG 直读 51.93 | 热缓存 202.69 | 同版本对照，热缓存 0 SELECT / 请求 |
| 抢购入口 QPS | PG 同步 50.87 | Lua + Stream 67.46 | 入口受理更快，不等于订单成交更快 |
| 实际落单 TPS | PG 同步 35.40 | Lua + Stream 31.42 | 本机异步组反而更低 |
| 提交可见端到端 p95 | PG 同步 921.56 ms | Lua + Stream 1,546.50 ms | 本机异步组延迟更高 |

读实验使用 2,000 本书、12 或 24 个用户、短时运行；这些是局部实验，不代表生产容量、SLA 或版本间全面提升。完整配置、失败 / 拒绝口径和 [原始 CSV / SQL / 拓扑证据](docs/performance/m5-raw/) 见 [性能报告](docs/performance/BT2-M5.md)。本次发布不重复压测。

### 验证命令与 CI

```powershell
# 发布相关检查：不启动数据库，不重复全量业务回归。
conda run -n booktrade python scripts/validate_release.py
conda run -n booktrade python -m unittest discover -s tests/release -v
conda run -n booktrade python scripts/release_check.py --history
npm.cmd --prefix frontend run typecheck
npm.cmd --prefix frontend run lint
npm.cmd --prefix frontend test
npm.cmd --prefix frontend run build
```

[GitHub Actions CI](.github/workflows/ci.yml) 自动检查发布配置、README 本地链接与截图、已存验收证据、历史敏感信息、后端编译和隔离开关；前端执行类型、lint、单测和构建。完整后端 182 项与浏览器结果按上表复用；需要重跑真实集成时，手动触发 [Backend integration](.github/workflows/backend-integration.yml)，或按 [演示运维手册](docs/operations/demo.md) 使用独立回归容器。托管 CI 的最终实际状态见 [发布交付记录](docs/release/PUBLICATION.md)。

## 项目结构

```text
src/                    # 模块化后端
  auth/ books/ reviews/ tags/    # 认证、书目与社区
  listings/ orders/             # 商品库存与交易
  flash_sales/ outbox/          # 抢购与可靠消息
  observability/ db/            # 指标、持久化模型与连接
migrations/             # Alembic 数据库迁移
frontend/               # Vue 页面、OpenAPI 类型、Vitest / Playwright
tests/                 # 后端测试（release/ 为无数据库发布检查）
benchmarks/             # Locust 与 SQL / 消息 / 拓扑实验驱动
scripts/                # 演示生命周期、幂等种子、验收与发布检查
deploy/                 # Nginx / Prometheus / Grafana 配置
docs/operations/        # 部署、演示、缓存、抢购与故障运维
docs/demo-catalog/      # 最新演示验收 JSON / XML 与真实截图
docs/performance/       # 性能方法、结论与原始证据
docs/release/           # 发布核验与关闭记录
compose*.yml            # 通用部署与隔离演示 / 测试 overlay
```

路由负责 HTTP，schemas 负责输入输出校验，service 承载业务流程，`src/db/models.py` 负责持久化映射。不为发布重新组织业务目录；阶段历史保留在 `progress.txt`、`feature-list.json` 和 [M5 历史验收报告](docs/BT2-ACCEPTANCE.md)。

## 已知边界与来源

- 不接真实支付，不开放生产抢购；Nginx、PostgreSQL 与关键 Redis 仍有单点，API 双副本不等于整栈高可用。
- SMTP 已接收但回执尚未提交时中断仍可能重复邮件；关键 Redis 灾难性丢失时，没有 PG 终态的受理可能为 `UNKNOWN`。有界 Worker 恢复不替代告警与人工排障。
- 本项目基于 [FastAPI Beyond CRUD 课程](https://jod35.github.io/fastapi-beyond-crud-docs/site/)及[原始仓库](https://github.com/jod35/fastapi-beyond-CRUD)扩展，保留有效 Git 作者历史；交易一致性、Outbox、缓存治理、抢购、部署观测和 Vue 联调为本项目扩展内容。仓库未新增覆盖全部历史素材的统一许可证。
