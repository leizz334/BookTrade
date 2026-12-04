# BT3-M0-T1 基线审计与恢复入口报告

## 1. Git 与任务基线复核

- **固定工作区**：`D:\Code\fastapi\fastapi-beyond-CRUD`（未新建 Worktree）。
- **单体发布基线**：`main` 与 `origin/main` 完全一致，HEAD SHA 为 `47f063fbd25d38f632bd9702ff94d8e5803613dd`。
- **演进分支**：已从 `47f063fbd25d38f632bd9702ff94d8e5803613dd` 创建 `microservices` 分支，`main` 分支保持原样冻结。
- **未跟踪文件保护**：原工作区既有未跟踪文件（`AGENTS.md`、`CLAUDE.md`、`BookTrade_Python后端_八股与项目面试高手答_V1.md`、`docs/plans/BookTrade_V4_Plan/`、`docs/plans/BookTrade_Microservices_Plan_V1/`、`scripts/demo_data/raw_zh_literature_history.py`、`tests/test-12/`）完整保留在 Git 暂存区外，零覆盖、零删除。
- **任务清单增量合入**：已将 `docs/plans/BookTrade_Microservices_Plan_V2/BOOKTRADE_BT3_FEATURE_LIST_SEED_V2.json` 的 7 个里程碑与 21 项任务增量导入 `feature-list.json`（保留既有 8 个里程碑、32 项任务状态与验证证据；新增授权仅 `BT3-M0`）。

## 2. 运行环境、WSL2 资源与共享宿主基线

- **Python 环境**：Conda `booktrade`（Python `3.11.18`），核心锁定版本：`FastAPI 0.111.0`、`Uvicorn 0.54.0`、`Alembic 1.13.1`、`SQLModel 0.0.18`、`SQLAlchemy 2.0.58`、`asyncpg 0.29.0`、`Pydantic 2.14.3`、`redis 5.0.7`、`Celery 5.4.0`、`kombu 5.3.7`、`HTTPX 0.27.0`、`PyJWT 2.8.0`、`prometheus-client 0.22.1`、`Pytest 9.2.0`、`ruff 0.4.8`。
- **前端环境**：Node `v22.20.0`、npm `10.9.3`、Vue 3 + TypeScript + Vite `6.4.6` + Vitest `3.2.7`。
- **WSL2 与 Docker 宿主实测**：
  - 发行版：`Ubuntu-24.04`（WSL2，16 vCPU，总内存 **`6.6 GiB`**，Swap `2.0 GiB`）。
  - 计划任务：`BookTrade-Demo` 保持 `Disabled`（未启用、未覆盖）；共享宿主任务 `WSL-Docker-Host` 保持 `Running`。
  - 共享宿主无关容器（8 个常驻 `healthy`，严禁触碰）：`adaptive-rag-showcase-{api,postgres,redis,qdrant}-1` 与 `adaptive-rag-real-agent-dev-{api,postgres,redis,qdrant}-1`。**关键端口避让**：宿主机 `127.0.0.1:8000` 与 `127.0.0.1:8001` 已被上述两个 API 容器占用；原单体配置使用 `5181`（演示前端/网关）、`18080`/`18105`（网关）、`15432`/`16379`（隔离测试库与 Redis）、`19090`/`13000`（按需监控）。BT3 微服务网关固定使用新端口 `127.0.0.1:18180`（观测按需使用 `18190`/`13100`/`16686`）。
  - 保留数据卷核验：`booktrade-m5-verify_*`、`booktrade-m4-verify_*`、`booktrade-m3-verify_*`、`booktrade-demo-regression_regression-postgres-v16` 及全部 `adaptive-rag-*` 数据卷完好无损。

## 3. 代码库全量盘点与跨模块耦合风险清单

### 3.1 API 规模与路由分布
- OpenAPI 暴露 **46 条路径 / 59 个 HTTP 操作**（含 `/auth/logout` 与 `/auth/refresh_token` 的兼容 `GET` 别名），另有非 Schema 运维端点 `/health/live`、`/health/ready`、`/metrics`。
- **跨服务路由越界风险（已纳入 V2.0 修正）**：
  1. `POST /api/v1/flash-sales/orders/{order_uid}/simulate-payment`（`src/flash_sales/routes.py:62`）路径位于 `/flash-sales` 前缀下，但直接调用 `order_service.confirm_payment` 修改 `orders` 与 `order_payments`，网关必须优先将其精确路由至 **Order Service**。
  2. `GET /api/v1/analytics/uv`（`src/analytics/routes.py:13`）读取书目访问写入的日 UV HyperLogLog，须明确划归 **Catalog Service**。
  3. `GET /api/v1/auth/me`（`src/auth/routes.py:145`、`src/auth/service.py:31`）通过 `selectinload(User.books)` 与 `selectinload(User.reviews)` 返回 `UserBooksModel`，拆库后需改为 Auth 经内部 HTTPX 只读聚合 Catalog 摘要。

### 3.2 ORM 表（11 张核心表）与外键耦合风险
当前 `src/db/models.py` 共定义 `users`、`books`、`tags`、`book_tags`、`reviews`、`book_favorites`、`listings`、`orders`、`order_items`、`order_payments`、`outbox_events`、`flash_activities`、`flash_requests`（11 张业务表 + 1 张关联表 + 1 张 Outbox 表），存在以下跨服务外键与 SQL 耦合：
1. **跨表搜索与预留快照耦合**：`src/listings/service.py:28-34,88-98`（`PUBLIC_LISTINGS`）与 `src/flash_sales/service.py:98-102` 单语句 `JOIN books, users` 并在分页前对 `Book.title/author/isbn` 执行模糊过滤；`src/orders/service.py:126-143` 在扣减库存 `UPDATE listings ... FROM books RETURNING ..., books.title` 中同语句抓取书名。→ **V2 方案**：在 `Trade/Inventory` 引入版本化 `book_catalog_projection` 与 `seller_projection`。
2. **删书与上架外键互斥耦合**：`src/books/service.py:120-134` 依赖 `fk_listings_book (ON DELETE RESTRICT)` 拦截有商品的书目删除，`src/listings/service.py:60` 对 `books` 加 `FOR KEY SHARE` 锁。→ **V2 方案**：`Catalog` 持久化 `DELETING` + `Inventory` 投影行锁与 `deletion_barrier`。
3. **每次认证请求直查 `users` 表耦合**：`src/auth/dependencies.py:55-68` 在每个受保护请求查 `users` 表核对 `password_hash` 指纹、`role` 与 `is_verified`。→ **V2 方案**：非对称短有效期 JWT 内嵌 `role`/`is_verified`/`cred_ver` + 认证 Redis 安全状态校验，抢购路径零 Auth RPC。
4. **密钥耦合**：`src/books/ranking.py:66` 与 `src/analytics/uv.py:36,51` 复用了 `Config.JWT_SECRET` 计算访客匿名摘要与签名 Cookie。→ **V2 方案**：Catalog 拆分独立 `CATALOG_TELEMETRY_SECRET`，绝不共享 Auth 签名私钥。

### 3.3 异步链路与增量依赖审计
- **Outbox 状态机风险**：`src/outbox/service.py:91-102` 的 `record_publish` 置 `DELIVERED` 并设 `120s` 回执超时，仅适用于同库 Celery 本地副作用（`VERIFY_EMAIL`、`INVALIDATE_DETAIL`、`RETURN_FLASH_STOCK`）；跨服务 RabbitMQ 消息若沿用将导致每 120s 误重投，必须在 `M2-T1` 拆分为 `RABBITMQ (PENDING -> PUBLISHED)` 与 `LOCAL_CELERY (PENDING -> DELIVERED -> COMPLETED)` 双通道。
- **抢购中间态映射风险**：`src/flash_sales/routes.py:116` 将 `"PROCESSING"` 映射为 `HTTP 503`（原含义为 Lua 入队前未决记录），`M4` 须拆分为入队前 `PREPARING (503)` 与跨服务落单中 `PROCESSING (202)`。
- **增量 Python 依赖盘点（`M0` 不安装，后续里程碑按需锁定版本）**：
  - `BT3-M1`：`cryptography`（`PyJWT[crypto]` 非对称签名需要，实测当前 `booktrade` 环境未安装 `cryptography`）。
  - `BT3-M2`：AMQP 异步客户端（如 `aio-pika`，或验证既有 `kombu` 持久化 Publisher Confirm + `basic.return` 能力后精确锁定）。
  - `BT3-M5`：`opentelemetry-api`、`opentelemetry-sdk`、`opentelemetry-exporter-otlp-proto-http`（或 `grpc`）。
- **辅助脚本细节记录**：Windows 下 `scripts/demo_regression.py start` 通过文本模式管道向 WSL 传入换行符时会因 CRLF (`\r\n`) 与已持久化的 LF (`\n`) 文件字节不等触发保护断言（密码本身完全一致）；直接使用同一私有环境文件启动 `compose.demo-test.yml` 及运行 `scripts/demo_regression.py stop` 均正常工作，无需重置或改写私有文件。

## 4. 真实验收与基线回归证据

1. **数据库迁移核验**：隔离回归库 `127.0.0.1:15432/booktrade_test` 在线 `alembic current` 与 `heads` 均为唯一 head `f620a0010007`；离线 `alembic upgrade head --sql` 成功生成 285 行 DDL。
2. **后端全量回归（真实隔离 PostgreSQL 16 + Redis 7）**：收集 **194 项**测试全部通过（首轮除抢购万级压测外的 192 项与前端构建并行时有 1 项百并发抢单触发 2s 连接池保护、成交仍精确为 10 单零超卖；无构建争用单独复跑 `tests/test_order_creation.py` 与 `tests/test_flash_acceptance.py` 7 项全绿，合计 **194 / 194 passed**）。
3. **前端与发布合规检查**：`npm.cmd --prefix frontend run typecheck`、`lint`、`test`（Vitest **8 文件 / 38 passed**）、`build`（Vite 生产构建成功）全部通过；`python scripts/validate_release.py` 返回 `passed: true, errors: []`；`ruff check src scripts` 零错误。
4. **环境清理确认**：已执行 `conda run -n booktrade python scripts/demo_regression.py stop`，仅停止 `booktrade-demo-regression-{db,redis}-1` 并保留卷；8 个 `adaptive-rag-*` 容器保持 `Up (healthy)`，`BookTrade-Demo` 保持 `Disabled`。
