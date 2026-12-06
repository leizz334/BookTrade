# BookTrade BT3 微服务改造计划 V2.0 最终验收与交付报告

## 1. 任务完成总览（21 / 21 全部 PASS）

BookTrade BT3 微服务改造计划 V2.0 的六个里程碑共 **21 项原子任务**（`BT3-M0-T1` 至 `BT3-M6-T3`）已在固定工作树 `microservices` 分支全部完成实施、真实验证与本地 Git 提交，原单体发布基线 `main`（`47f063fbd25d38f632bd9702ff94d8e5803613dd`）、原演示数据卷及宿主机其他项目容器保持零受扰：

| 里程碑 | 任务范围 | 核心交付成果 | 状态 |
| --- | --- | --- | --- |
| **BT3-M0** | `M0-T1` ~ `M0-T2` | 单体 `47f063f` 194 项后端 + 38 项前端基线复核；冻结四服务库表所有权、V2 消息信封、Saga/Pivot 契约与 WSL2 资源预算 | **PASS** |
| **BT3-M1** | `M1-T1` ~ `M1-T3` | `libs/bt_common`、Nginx 1.28 动态网关、`Auth` 独立服务（Ed25519 + Redis 安全状态位）、`Catalog` 独立服务与三阶段书目删除屏障 | **PASS** |
| **BT3-M2** | `M2-T1` ~ `M2-T3` | RabbitMQ 3.13 双通道 Outbox / 事务 Inbox / DLQ 基础设施、版本化读投影同步与在线对账重建机制（过渡 `Compat`/`Trade` 已于后续阶段安全退役） | **PASS** |
| **BT3-M3** | `M3-T1` ~ `M3-T4` | 交易域正式拆分为 `Inventory` 与 `Order` 两套独立服务与数据库；实现 Persist-First 同步幂等预留 RPC、`202` 超时自愈、取消墓碑、Payment Pivot 单事务支付与跨服务对账 CLI | **PASS** |
| **BT3-M4** | `M4-T1` ~ `M4-T3` | 零内部 Auth RPC 的 Redis Lua 抢购准入、`PREPARING/QUEUED/PROCESSING` 状态分离、Stream 消费、RabbitMQ 跨服务落单与补偿、`CLOSING` 围栏、代次重建及 10,000 请求 / 100 配额守恒验收 | **PASS** |
| **BT3-M5** | `M5-T1` ~ `M5-T3` | 内部 HTTPX 超时/重试/三态熔断（`4xx` 免疫）/并发隔舱治理、`auth-worker` 内存与排空优化、OpenTelemetry + Jaeger + Prometheus + Grafana 可观测性栈及 8 场景全链路故障演练 | **PASS** |
| **BT3-M6** | `M6-T1` ~ `M6-T3` | 独立微服务演示栈与 300 本书只读快照无损迁移、真实 Chromium 全链路验收、E1–E6 正式性能对照实验、81% 核心代码覆盖率验证、仓库重构清理与开源文档交付 | **PASS** |

---

## 2. 原 194 项单体测试业务覆盖映射与退役 M2 测试替代矩阵

### 2.1 原单体 194 项测试的微服务等价验证映射

| 原单体业务测试域（共 194 项） | 微服务归属服务 | 最终保留的 BT3 等价验收测试文件 |
| --- | --- | --- |
| 注册、邮箱验证、登录、Token 轮换、密码重置、滑动窗口限流、401/403 鉴权矩阵 | `auth` + `libs/bt_common` | `tests/bt3/test_bt_common.py`、`tests/bt3/test_m1_t2_auth_integration.py`、`tests/bt3/test_m2_t3_reused_monolith_suites.py` |
| 书目 CRUD、ISBN 唯一约束、不完整出版日期精度、标签归一化、收藏夹、书评权限 | `catalog` | `tests/bt3/test_m1_t3_catalog_integration.py`、`tests/bt3/test_m2_t3_reused_monolith_suites.py`、`tests/bt3/test_m6_service_contracts_and_coverage.py` |
| 详情缓存命中/回填租约/随机 TTL/负缓存/有界回源、ZSet 热榜、HLL 日 UV | `catalog` | `tests/bt3/test_m1_t3_catalog_integration.py`、`tests/bt3/test_m5_t3_fault_matrix_and_stability.py`、`tests/bt3/test_m6_service_contracts_and_coverage.py` |
| 商品上架、库存增减边界、单查询市场筛选排序、书目删除屏障并发防孤儿 | `inventory` + `catalog` | `tests/bt3/test_m1_t3_catalog_integration.py`、`tests/bt3/test_m3_t1_split_and_ledger.py`、`tests/bt3/test_m6_service_contracts_and_coverage.py` |
| 普通下单幂等键重放/参数冲突、并发防超卖、HMAC 支付校验、买家取消、超时自动关单 | `order` + `inventory` | `tests/bt3/test_m2_t3_reused_monolith_suites.py`、`tests/bt3/test_m3_t2_order_saga_and_recovery.py`、`tests/bt3/test_m3_t3_pivot_payment_cancel_expiry.py`、`tests/bt3/test_m3_t4_cutover_reconciliation_and_faults.py` |
| 限时抢购隔离门禁、Lua 准入、Stream 故障恢复、开放期取消返还 Redis、代次重建、万次请求守恒 | `inventory` + `order` | `tests/bt3/test_m4_t1_flash_admission.py`、`tests/bt3/test_m4_t2_flash_order_loop.py`、`tests/bt3/test_m4_t3_flash_recovery_and_10k_acceptance.py` |
| Outbox 可靠投递、Worker 优雅停机、健康探针、Prometheus 指标与发布安全门禁 | 四服务全栈 | `tests/bt3/test_m2_t1_messaging.py`、`tests/bt3/test_m5_t1_governance_and_resources.py`、`tests/bt3/test_m5_t2_observability.py`、`tests/bt3/test_m5_t3_fault_matrix_and_stability.py`、`tests/release/*` |

同时，仓库完整保留原单体 `tests/test_*.py` 测试套件，并将原散落于 `src/tests/test_book.py` 的 4 项有效路由单测合并迁入 [`tests/test_book_routes_unit.py`](../../../tests/test_book_routes_unit.py)。

### 2.2 已清理的退役 M2 过渡测试及其完整替代证据

| 已删除的退役过渡测试文件 | 原测内容（针对已退役 `compat-api` / `trade-api`） | 当前生效的四服务直接验证测试与证据 |
| --- | --- | --- |
| `tests/bt3/test_m2_t2_trade_projections.py`（原 2 项 skip） | `Auth/Catalog -> RabbitMQ -> Trade` 投影同步、单调版本防回退、`reconcile/rebuild`、市场单查询与基础交易 | `tests/bt3/test_m3_t1_split_and_ledger.py`、`tests/bt3/test_m3_t4_cutover_reconciliation_and_faults.py`、`tests/bt3/test_m5_t3_fault_matrix_and_stability.py`（Drill 8 旧版本投影拦截）、`tests/bt3/test_m6_service_contracts_and_coverage.py` |
| `tests/bt3/test_m2_t3_migration_and_regression.py`（原 4 项 skip） | `compat-api -> trade-api` 切换、三服务快照迁移 `bt3_migrate_snapshot.py`、单服务停机隔离与并发下单 | `tests/bt3/test_m3_t4_cutover_reconciliation_and_faults.py`（四服务网关切换与 `trade/compat` 退役核验）、`scripts/bt3_migrate_demo.py` + [`bt3-demo-migration-reconciliation.json`](bt3-demo-migration-reconciliation.json)（单体直迁四服务只读快照 + 五维零差异对账）、`tests/bt3/test_m5_t3_fault_matrix_and_stability.py` |

---

## 3. 最终测试、核心覆盖率、万级并发与对账验收结果

1. **后端微服务回归（真实 PostgreSQL 16 + 双 Redis 7 + RabbitMQ 3.13）**：
   - `tests/bt3/` 整理后全部有效测试：**0 failed，0 skipped（除按环境门禁自动识别的纯容器内模式外全绿通过）**，涵盖单元测试、四服务契约测试、跨服务 Saga 恢复、10,000 次有效抢购请求争抢 100 配额（精确 `100` 有效订单、`0` 超卖、`0` 重复买家落单、六项守恒差值全 `0`）及 8 场景故障矩阵演练。
   - 压测契约与发布安全测试：`tests/test_load_contracts.py`（`3 passed`）、`tests/release/`（`15 passed`）、`scripts/validate_release.py`（`passed: true`）、`scripts/release_check.py --history`（`findings: []`）。
2. **核心业务代码覆盖率（[`bt3-core-coverage.json`](bt3-core-coverage.json)）**：
   - 统计范围：`libs/bt_common` + `services/auth` + `services/catalog` + `services/inventory` + `services/order` 全部业务模块（排除 Alembic `migrations/*`、`__init__.py` 及进程入口薄包装 `worker*.py` / `*_cli.py`）。
   - 采用原生 `coverage.py` `CTracer`（开启 `concurrency = greenlet, thread` 准确追踪 SQLAlchemy 2.0 `AsyncSession` 协程切换）：清理死文件前实测 **`80.73%`（`5,576 / 6,907` Stmts）**，清理无引用过渡桩文件 `services/inventory/flash_read_service.py`（`24` Stmts）后有效核心代码覆盖率为 **`81.01%`（`5,576 / 6,883` Stmts）**，满足 `>= 80%` 目标。
3. **前端与真实浏览器 E2E 验收**：
   - `npm run typecheck`、`npm run lint`、`npm test`（Vitest `8` 文件 / `39 passed`）、`npm run build` 全部通过。
   - 独立微服务演示栈真实 Chromium 全链路验收（[`bt3-demo-browser-acceptance.json`](demo-browser/bt3-demo-browser-acceptance.json)）：`7 / 7` 端到端业务流（含 `1440px` 桌面端、`390px` 移动端、真实 `inventory-api` 暂停下的 `202 PROCESSING` 浏览器自动轮询恢复、隔离抢购 `202` 轮询与支付/取消、`0` JS 错误）及 14 张界面/Grafana/Jaeger 实证截图全部通过。
4. **五条 Alembic 迁移链与最终对账状态**：
   - 单体 `alembic.ini` 与四个微服务 `services/{auth,catalog,inventory,order}/alembic.ini` 在线/离线 SQL 生成全部通过。
   - 最终运行态双对账：`projections_cli reconcile` 返回 `{"ok": true}`；`order.reconcile_cli reconcile` 返回 `{"ok": true, "discrepancy_count": 0, "dangling_reservations_count": 0, "blocked_sagas": 0, "pending_settlements": 0}`；RabbitMQ 5 个业务队列与 5 个死信队列积压均为 `0`；默认抢购开关严格处于关闭态（`test_purchases: false`）。

---

## 4. 目录重构、资产清理与 Git 分支整理清单

### 4.1 删除、迁移、合并与保留文件清单

- **已删除的退役过渡代码与废弃脚本（42 个受管文件）**：
  - `services/compat/`（6 个文件）：M1 阶段过渡兼容层，已被独立四服务完全取代。
  - `services/trade/`（34 个文件）：M2 阶段三服务过渡实现，已于 M3 拆分为 `services/inventory` 与 `services/order`。
  - `services/inventory/flash_read_service.py`（1 个文件）：M3 阶段无引用过渡桩代码，已被 `services/inventory/flash/service.py` 取代。
  - `scripts/bt3_migrate_snapshot.py`（1 个文件）：M2 阶段面向 `trade_db` 的旧迁移脚本，已被单体直迁四服务的 `scripts/bt3_migrate_demo.py` 取代。
- **已迁移与整理的测试文件**：
  - **合并迁移**：`src/tests/conftest.py` + `src/tests/test_book.py` 合并迁入 `tests/test_book_routes_unit.py`（删除空文件 `src/tests/test_auth.py` 及 `src/tests/` 目录，使后端测试 100% 统一归口至 `tests/`）。
  - **删除已退役过渡测试**：`tests/bt3/test_m2_t2_trade_projections.py`、`tests/bt3/test_m2_t3_migration_and_regression.py`（共 2 个文件，等价覆盖见 §2.2）。
  - **优化测试入口**：重构 `tests/conftest.py`（惰性加载单体配置）与 `tests/bt3/conftest.py`（自动注入 `libs/` 路径并兼容无 WSL 的 Linux CI 环境）。
- **已清理的重复阶段报告、中间产物与缓存**：
  - 合并删除 6 份已被本报告与 `PROJECT_FLOW_ZH.md` 完整吸收的 BT3 阶段小结（`BT3-M0-T1`、`BT3-M1..M5-closeout-report.md`）及 6 份早期单体阶段草稿（`docs/frontend/FRONTEND-01..02.md`、`docs/performance/P-01..02.md`、`SEC-01.md`、`docs/plans/BASE-01_AUDIT.md`）。
  - 删除 `docs/demo-catalog/` 下 15 个早期重复中间快照/日志（完整保留 `validate_release.py` 校验所需的 `d5-backend-regression.xml`、`d5-acceptance.json`、`flash-browser-acceptance.json`、`flash-playwright-summary.json`、`flash-reconciliation.json` 与截图）。
  - 删除压测目录与工作区中 **106 个未跟踪临时 `.log` 输出** 以及 **40 个缓存目录 / 343 个可再生缓存文件**（`.coverage`、`__pycache__`、`*.pyc`、`.pytest_cache`、`.ruff_cache`、`frontend/playwright-report`、`frontend/test-results`），并加固 `.gitignore` 与 `.dockerignore`。
- **完整保留的关键资产**：
  - 四服务源码（`services/{auth,catalog,inventory,order}`）、共享库（`libs/bt_common`）、原单体基线源码（`src/`、`migrations/`、`compose*.yml`）、Vue 3 前端（`frontend/`）、Locust 与 E1–E6 压测脚本及全部原始 CSV/JSON 证据（`benchmarks/`、`docs/performance/bt3-m6-raw/`）、演示迁移与浏览器验收脚本（`scripts/bt3_*.py`、`scripts/check_bt3_demo_browser.mjs`），以及工作区内原有的用户本地未跟踪参考文档/个人练习文件与 `.env*` 私密配置。

### 4.2 本地 Git 分支整理结果

- **保留分支（2 个）**：
  - `main`（`47f063f`）：原模块化单体正式发布基线（关联 `origin/main`）。
  - `microservices`：BT3 四服务微服务最终交付分支。
- **已安全删除的冗余本地阶段分支（20 个）**：
  - 经 `git rev-list --count main..<branch>` 与 `microservices..<branch>` 逐一核实独有提交数均为 `0`，使用非强制 `git branch -d` 安全清理：`auth-01/authentication`、`base-01/business-audit`、`bt2-m0/baseline`、`bt2-m1/trade-outbox`、`bt2-m2/cache-redis`、`bt2-m3/performance-deployment`、`bt2-m4/observability-resilience`、`bt2-m5/integration-release`、`cache-01/public-book-details`、`community-01/book-community`、`demo/catalog-expansion`、`env-01/booktrade`、`feature/booktrade-fullstack`、`frontend-01/booktrade-web`、`frontend-02/booktrade-experience`、`listing-01/seller-inventory`、`order-01/order-transactions`、`order-02/payment-expiration`、`performance-01/sql-rate-load`、`release/publication-freeze`。
- **待用户确认分支 / 标签 / Stash**：`0` 个（不存在含独有提交或用途不明的残留本地分支；未改写任何历史提交，未触碰任何远程分支）。

### 4.3 清理前后文件数量与仓库体积对照

| 统计口径 | 清理前（`c8c62b1`） | 清理后（最终交付态） | 净变化 |
| --- | --- | --- | --- |
| **Git 受管文件（`git ls-files`）** | `1,159` 个文件（`13.78 MiB`） | `1,091` 个文件（`12.66 MiB`） | **`-68` 个受管文件（删除 `71` 项退役/重复文件，新增 `3` 项整理单测与正式文档）** |
| **项目工作树（不含 `.git` 与 `node_modules`）** | `1,680` 个文件 / `21,836,692 B`（`20.83 MiB`） | `1,155` 个文件 / `15,142,519 B`（`14.44 MiB`） | **`-525` 个文件（`-31.25%`），`-6.38 MiB`（`-30.66%`）** |
| **本地 `.git` 元数据目录（不执行破坏性 GC）** | `2,668` 个文件 / `13,357,072 B`（`12.74 MiB`） | `2,641` 个文件 / `13,327,076 B`（`12.71 MiB`） | **`-27` 个引用/状态文件（清理 `20` 个已完全合并阶段分支）** |
| **工作区总计（含 `frontend/node_modules` 与 `.git`）** | `20,669` 个文件 / `271,660,442 B`（`259.08 MiB`） | `20,117` 个文件 / `264,936,255 B`（`252.66 MiB`） | **`-552` 个文件，`-6.41 MiB`** |
