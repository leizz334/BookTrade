# BT3-M5 执行与验收报告（服务治理、可观测性、全链路故障矩阵与资源稳定性）

> 分支：`microservices`（固定 Worktree `D:\Code\fastapi\fastapi-beyond-CRUD`，保留 `main` 于 `47f063fbd25d38f632bd9702ff94d8e5803613dd` 不动，保留所有原有未跟踪文件、M5 演示数据卷 `booktrade-m5-verify_*`、已停用 `BookTrade-Demo` 任务与 8 个健康 `adaptive-rag-*` 服务，未执行 `git push`）。
> 授权范围：`BT3-M5-T1`、`BT3-M5-T2`、`BT3-M5-T3`（未提前进入 `BT3-M6`，未执行正式单体 vs 微服务 Locust 性能对照矩阵，未引入 Kafka/Kubernetes）。

---

## 1. 三项任务验收结果与 Git 提交

| 任务 ID | 状态 | 核心交付物 | 实测验收摘要 |
|---|---|---|---|
| **BT3-M5-T1** | **PASS** (`013cac1`) | 新增 [resilience.py](file:///d:/Code/fastapi/fastapi-beyond-CRUD/libs/bt_common/resilience.py)（三态 `CircuitBreaker` `CLOSED/OPEN/HALF_OPEN` + `ConcurrencyBulkhead` + 低基数指标）；升级 [http_client.py](file:///d:/Code/fastapi/fastapi-beyond-CRUD/libs/bt_common/http_client.py) 分阶段超时预算与有界抖动重试（上限 `<= 2`，严格限定安全 GET/HEAD 或显式 `idempotent_write=True`，4xx 免疫，`InternalCircuitOpenError` / `InternalBulkheadError` 继承 `InternalClientError` 保留未知语义）；[nginx.conf](file:///d:/Code/fastapi/fastapi-beyond-CRUD/deploy/bt3/nginx/nginx.conf) 明确区分网关自身 `/health/ready`（`scope: gateway_only`）与服务级 `/health/services/{auth,catalog,inventory,order}/ready`；4 服务 Worker + RabbitMQ Consumer + Stream Consumer 实现 10s 真优雅排空；基于实测剖析优化 `auth-worker`（保持 `mem_limit: 224m` 不变） | `test_m5_t1` + `test_bt_common` + `test_m1_t1` + `test_m1_t2` + `test_m3_t2` **18/18 passed (`144.10s`)**；4 个 Worker `SIGTERM` 排空均为 `exit_code=0`、`OOMKilled=false`、`force_cancelled=0`；`auth-worker` 持续 180 事件压测 RSS 从 M4 回归后 `188.3 MiB (84.1%)` 降至 `150.3 MiB (67.1%)`，排空耗时 `106.72s -> 37.34s`（每 60 事件波次 `<1.5s`） |
| **BT3-M5-T2** | **PASS** (`2620b66`) | 新增 [tracing.py](file:///d:/Code/fastapi/fastapi-beyond-CRUD/libs/bt_common/tracing.py)（轻量 OTLP/HTTP fail-open 导出、W3C `traceparent` 传播 + `FOLLOWS_FROM` Span Link、敏感字段自动脱敏；`requirements.txt` 精确锁定 `opentelemetry-api/sdk/exporter-otlp-proto-http==1.29.0`，不引入重型 `grpcio`）；打通 Nginx、FastAPI、HTTPX、RabbitMQ Outbox/Inbox、Redis Stream 与 Order Saga 全链路关联（`request_id`/`trace_id`/`event_id`/`order_uid`/`reservation_id`）；扩展低基数 Prometheus 指标（严格区分 202 抢购受理与 PG 真实落单及端到端耗时、Outbox 积压/年龄、5 业务队列 + 5 DLQ 深度、Saga 未决/BLOCKED、库存守恒差异）；新增 `deploy/bt3/observability/*` 按需 `--profile observability`（4 容器总限额 `896 MiB`）、11 条告警规则、10 面板 Grafana 大盘 `booktrade-bt3-ops` 与 `scripts/bt3_stack.py --profile` | `tests/bt3/test_m5_t2_observability.py` **2/2 passed (`24.34s`)**：Jaeger 实查 4 条完整跨服务真实链路；`9/9` Prometheus 抓取目标 `UP`、零高基数/UUID 标签、零凭据泄露、`11/11` 告警规则加载、`Grafana` 双数据源与 10 面板就绪；停 OTel Collector + Jaeger 验证核心交易 `fail-open` (`<3s` 正常下单/取消) |
| **BT3-M5-T3** | **PASS** (`<commit-recorded-in-closeout>`) | 新增 [test_m5_t3_fault_matrix_and_stability.py](file:///d:/Code/fastapi/fastapi-beyond-CRUD/tests/bt3/test_m5_t3_fault_matrix_and_stability.py) 覆盖 8 组四服务全链路故障演练、隔离半径、恢复耗时、DLQ 毒丸排空、乱序投影防御、支付/取消并发竞态、伪造内部头/RBAC 防护与双对账；演练实战暴露并修复 2 处真实生产级稳定性缺陷：① [messaging.py](file:///d:/Code/fastapi/fastapi-beyond-CRUD/libs/bt_common/messaging.py) 中 `aio_pika` `queue.iterator(timeout=0.5)` 触发每 0.5s 关闭重连风暴（修复后 RabbitMQ 空闲 CPU `31.5% -> 0.21%`、`order-worker` RSS `93.7 -> 76.2 MiB`）；② [messaging.py](file:///d:/Code/fastapi/fastapi-beyond-CRUD/libs/bt_common/messaging.py) `export_rabbitmq_queue_metrics` 在 Broker 断开时对已关闭连接调 `conn.channel()` 导致 `inventory-worker` `_relay_and_audit_loop` 静默退出（加固 5s 总超时、`conn.is_closed` 守卫、4 服务 Worker 异常不自杀及 `pool_pre_ping=True`）；同步消除 `auth-worker` 邮件发送路径对 `fastapi_mail`/`security.py` 的重型依赖与 `tracing.py` 延迟导入 | M5 组合验收 `test_m5_t1 + t2 + t3` **7/7 passed (`156.22s`)**；**全量连续无中断 `tests/bt3/` 回归 `48 passed, 6 skipped, 0 failed` (`1197.70s` / `19m 57s`)**（6 跳过严格为已退役 M2 `trade-api` 专属用例）；5 条 Alembic 离线 SQL 链、单体无库单测（`18 passed, 5 skipped`）、前端 `typecheck/lint/39 Vitest/build`、Ruff、`validate_release`、`release_check --history`、双对账（`0` 差异）与 10 条 RabbitMQ 队列/DLQ（全 `0`）全绿 |

---

## 2. 服务治理配置与实测结果（超时、重试、熔断、隔舱与优雅停机）

### 2.1 HTTPX 内部调用治理矩阵（[http_client.py](file:///d:/Code/fastapi/fastapi-beyond-CRUD/libs/bt_common/http_client.py)、[resilience.py](file:///d:/Code/fastapi/fastapi-beyond-CRUD/libs/bt_common/resilience.py)）

| 调用路径 | 超时预算 (`connect/read/write/pool/total`) | 有界重试策略 | 熔断器 (`CLOSED/OPEN/HALF_OPEN`) | 隔舱 (`max_concurrent / acquire_timeout`) | 异常语义保护 |
|---|---|---|---|---|---|
| `auth -> catalog/inventory/order` (`/auth/me` 聚合读) | `0.2s / 0.8s / 0.3s / 0.3s / 1.2s` | 安全 GET，最多 `1` 次退避重试（`4xx` 不重试） | 阈值 `5` 次，开路 `10s`，半开 `2` 探针，连续 `2` 成功恢复 | `max=12` / `0.05s` | 熔断/超时仅降级局部聚合字段，绝不阻塞登录/验签 |
| `catalog -> inventory` (书目删除屏障) | `0.2s / 1.0s / 0.3s / 0.3s / 1.5s` | 显式幂等写，最多 `1` 次（仅连接/5xx，不放大重试） | 阈值 `5` 次，开路 `10s`，半开 `2` 探针，连续 `2` 成功恢复 | API `max=8` / `0.05s`；Worker `max=4` / `0.05s` | 超时/熔断保留 `DELETING` 状态由 Worker 幂等恢复，绝不误删在售书目 |
| `order-api -> inventory` (普通下单同步预留) | `0.3s / 1.8s / 0.3s / 0.5s / 2.8s` | 同步热路径 `retries=0`（避免叠加阻塞与流量放大） | 阈值 `5` 次，开路 `10s`，半开 `2` 探针，连续 `2` 成功恢复 | `max=24` / `0.25s`（实测 16 并发突发零误限流） | `InternalCircuitOpenError` / `InternalBulkheadError` 均属 `InternalClientError`，统一按**结果未知**返回 `202 PROCESSING`，由 `order-worker` 核查/墓碑收敛，**严禁直接触发库存补偿** |
| `order-worker -> inventory` (Saga 恢复与对账查询) | `0.3s / 1.5s / 0.3s / 0.5s / 2.5s` | 幂等查询/释放最多 `1` 次，总尝试受 `MAX_BOUNDED_RETRIES=2` 封顶 | 阈值 `5` 次，开路 `10s`，半开 `2` 探针，连续 `2` 成功恢复 | `max=6` / `0.05s` | 保护恢复后台不打爆 Inventory 连接池，4xx 确定业务响应绝不污染熔断器 |

### 2.2 优雅停机与就绪语义实测
- **网关 vs 服务级就绪分离**：停止 `catalog-api` 时，`GET /health/ready` 明确返回 `200 {"status": "ready", "service": "gateway", "scope": "gateway_only"}`（不误导全局健康），`auth`/`inventory`/`order` 探针保持 `200`，仅 `/health/services/catalog/ready` 精准返回 `502`。
- **四服务 Worker 优雅排空（`docker stop -t 20`）**：`auth-worker`、`catalog-worker`、`inventory-worker`（含 RabbitMQ 3 消费者 + Redis Stream Consumer + Outbox Relay）与 `order-worker`（含 RabbitMQ 2 消费者 + Saga 恢复 + Outbox Relay）均在 10s 排空窗内完成在途事务与 ACK，`ExitCode = 0`、`OOMKilled = false`、`force_cancelled = 0`。

---

## 3. 分布式链路追踪与可观测性实测证据（Jaeger / Prometheus / Grafana）

### 3.1 真实 Jaeger 跨服务 Trace 实证（最终全量 48/48 回归实采）
所有链路均携带 `W3C traceparent` 与 `X-Request-ID`，异步 RabbitMQ Outbox/Inbox 及 Redis Stream 消费者保留 `FOLLOWS_FROM` Span Link 并关联 `request_id`、`trace_id`、`event_id`、`order_uid`、`reservation_id`：

| 核心业务链路 | 实测 Jaeger `trace_id` | Span 数量 | 实证覆盖节点与语义 |
|---|---:|---:|---|
| **普通下单同步路径** | `8c355c4b667e41ff8f06161115433efc` | `3` | `order-api (HTTP)` -> `httpx POST /internal/v1/reservations` -> `inventory-api` |
| **支付 Pivot + 异步库存核销** | `15858d1600c745d6af25e8cefb8fbdf5` | `5` | `order-api`（PAID + Outbox 同事务）-> `order-worker` Relay -> `inventory-worker` Inbox（`FOLLOWS_FROM`）-> `inventory.reservation_committed.v1` -> `order-worker` 回复收敛 `COMMITTED` |
| **买家取消 + 异步库存补偿** | `dbadb16ea34443fa94eea988dfee403a` | `5` | `order-api`（CANCELLED + Release Outbox）-> `order-worker` Relay -> `inventory-worker` Inbox（`FOLLOWS_FROM`）-> `inventory.reservation_released.v1` -> `order-worker` 回复收敛 `RELEASED` |
| **跨服务高并发抢购落单** | `9f2194405b5c4747818fa3460ba6cd0e` | `6` | `inventory-api`（Redis Lua `202 QUEUED`）-> `inventory-worker` `StreamConsumer`（Redis Stream `FOLLOWS_FROM` Span Link + PG 预留 + `flash.stock_reserved.v1` Outbox）-> `order-worker` Inbox 建正式订单 -> `flash.order_created.v1` -> `inventory-worker` 收敛 `SUCCEEDED` |

### 3.2 Prometheus 指标、11 条告警规则、Grafana 大盘与 Fail-Open
- **抓取目标**：`9 / 9` 全部 `UP`（`bt3-auth-api`、`bt3-auth-worker`、`bt3-catalog-api`、`bt3-catalog-worker`、`bt3-inventory-api`、`bt3-inventory-worker`、`bt3-order-api`、`bt3-order-worker`、`bt3-otel-collector`）。
- **低基数与安全审计**：实测所有时间序列标签零出现 `user_id`/`user_uid`/`order_id`/`order_uid`/`reservation_id`/`request_id`/`email`/`token` 或任意 UUID 字符串；[tracing.py](file:///d:/Code/fastapi/fastapi-beyond-CRUD/libs/bt_common/tracing.py) 单元测试验证 `password`/`jwt`/`token`/`secret`/`authorization`/`cookie`/`private_key` 自动清洗。
- **抢购吞吐口径显式分离**：`bt3_flash_admissions_total{outcome}` 仅统计 HTTP 202/409/503 入口受理，`bt3_orders_created_total{kind="flash"|"ordinary"}` 严格统计 PG 权威正式订单创建，`bt3_order_e2e_seconds{kind}` 统计端到端真实落单耗时。
- **11 条告警规则（[alerts.yml](file:///d:/Code/fastapi/fastapi-beyond-CRUD/deploy/bt3/observability/prometheus/alerts.yml)）**：全量回归后 11/11 均处于 `inactive`（零误报、零活跃严重告警）：`BT3ServiceTargetDown`、`BT3High5xxErrorRate`、`BT3CircuitBreakerOpen`、`BT3DBPoolSaturation`、`BT3OutboxBacklogStalled`、`BT3RabbitMQDLQNonEmpty`（回归期间曾真实捕获 `test_m4_t2` 合成测试遗留的 1 条 DLQ 消息并促使测试清理闭环）、`BT3SagaBlocked`、`BT3SagaInflightBacklog`、`BT3StaleInventoryReservations`、`BT3InventoryConservationMismatch`、`BT3AuthWorkerNotConsuming`。
- **Grafana 10 面板大盘（[bt3-ops-dashboard.json](file:///d:/Code/fastapi/fastapi-beyond-CRUD/deploy/bt3/observability/grafana/dashboards/bt3-ops-dashboard.json)）**：UID `booktrade-bt3-ops`，自动配置 Prometheus + Jaeger 双数据源，覆盖请求延迟/5xx、熔断与隔舱、DB 连接池、抢购 202 vs 真实订单创建、端到端耗时、Outbox 积压/年龄、RabbitMQ 队列与 DLQ、Saga 未决/BLOCKED、库存守恒与 `auth-worker` 消费健康。
- **可观测性 Fail-Open 验证**：真实停止 `otel-collector` 与 `jaeger` 后，普通下单与取消在 `<3s` 内正常返回 `201`/`200` 且日志仅降级记录 `OTLP trace export deferred`，对核心交易零阻塞。

---

## 4. 四服务全链路故障演练矩阵与物理 SPOF 诚实披露

### 4.1 八组故障演练实测结果（[test_m5_t3_fault_matrix_and_stability.py](file:///d:/Code/fastapi/fastapi-beyond-CRUD/tests/bt3/test_m5_t3_fault_matrix_and_stability.py)）

| 演练场景 | 故障隔离半径（受影响 vs 保持可用） | 实测恢复时间 | 核心一致性与安全验证 |
|---|---|---:|---|
| **Drill 1：Auth Service 停机** | 登录/刷新/`/auth/me` 受影响；**Catalog 公共读、Inventory 列表、Order 已签发 Token 保护接口全部 `200`**（本地 Ed25519 + `redis-critical` 验签） | **`2.09s`** | 停机期间 0 Auth HTTP RPC；恢复后 `/auth/me` 立即 `200` |
| **Drill 2：`redis-cache` + Catalog 停机** | `redis-cache` 停机后图书读自动回源 PG（`200`）；`catalog-api` 停机后仅书目接口 `502`，**Inventory/Order 正常读写与下单（依赖读投影）** | 缓存 **`4.25s`** / Catalog **`2.09s`** | 网关 `/health/ready` 保持 `200 (gateway_only)`，`/health/services/catalog/ready` 准确报 `502` |
| **Drill 3：Inventory 停机** | 下单同步预留受阻但**返回 `202 PROCESSING`（写入独立 `saga_operations`）**，Catalog 删除书目停留在 `DELETING (503)`；Auth/Catalog 读不受影响 | **`2.02s`** | 恢复后 Saga 自动核实并收敛（`PENDING_PAYMENT` / 墓碑 `CANCELLED`），滞留 `DELETING` 书目由 `catalog-worker` 自动终结 |
| **Drill 4：Order 停机** | 仅订单接口 `502`；**Auth、Catalog、Inventory 列表与搜索全部 `200`** | **`2.05s`** | 恢复后订单接口立即 `200`，零数据丢失 |
| **Drill 5：支付 Pivot 期间 RabbitMQ 停机 + DLQ 演练** | **Payment Pivot 仍原子提交 `200 PAID`** 并落 `inventory.commit_reservation.v1` Outbox；仅异步库存核销延迟 | Broker **`7.28s`** / 核销收敛 **`10.20s`** | Broker 恢复后 Outbox 自动重推收敛 `COMMITTED`；注入畸形毒丸消息精准进入 `bt3.inventory.projections.dlq` 且不影响正常队列，审计后排空归 `0` |
| **Drill 6：`redis-critical` 停机（共享 SPOF）** | **四服务就绪探针与所有保护接口严格 `fail-closed 503 authentication_unavailable`**；公共无鉴权书目读保持 `200` | 服务 **`1.05s`** / `auth-worker` **`0.47s`** | 宁拒不放行，绝不绕过吊销/封禁/版本校验；恢复后 `auth-worker` 探针亚秒级自愈 |
| **Drill 7：PostgreSQL 重启（共享 SPOF）** | 全部写路径与鉴权依赖 DB 短暂不可用（真实物理 SPOF） | **`5.44s`** | 得益于 `pool_pre_ping=True` 与 Worker 异常加固，4 服务 API 与 Worker 均无人工干预自动重连，零脏状态 |
| **Drill 8：乱序投影、并发竞态与网关安全边界** | 无服务中断 | 即时 | 迟到 `version=1` 书目事件被单调版本守卫静默拒绝（`dlq=0`，保留 `v2`）；4 线程支付 vs 取消并发严格仅 1 胜者（`[200, 409, 200, 409]`，`PAID -> COMMITTED`）；伪造 `X-Internal-*` 与越权访问均 `403`，`/internal/*` 与 `/metrics` 外网返回 `404` |

### 4.2 诚实披露：单机 WSL2 下的物理共享单点（SPOF）边界
本项目在单机 WSL2 Compose 环境中实现的是**服务级进程、数据库逻辑权限（4 个隔离库 + 独立最小权限角色）与异步域故障隔离**，**不宣称具备多机高可用**：
- **PostgreSQL**（单实例多库）：重启会中断全站写操作与 DB 依赖读（Drill 7 实测 `5.44s` 自动恢复，无数据损坏）。
- **Redis-Critical**（单实例）：故障触发全站保护路径 `fail-closed 503` 与抢购准入关闭（Drill 6 实测 `1.05s` 自动恢复）。
- **RabbitMQ**（单实例）：故障延迟异步投影同步与库存核销/释放，但**不阻塞**同步下单、支付 Pivot 与 Redis 抢购准入（Drill 5 实测恢复后 `10.20s` 自动追平）。
- **Nginx Gateway**（单入口容器）：负责动态 DNS 路由、安全头剥离与内网隔离，单实例重启会短暂中断外部入口。

---

## 5. `auth-worker` 专项优化与 WSL2 资源/连接池实测核验

### 5.1 `auth-worker` 优化前后实测对比（`mem_limit: 224m` 严格不变）
基于 `/proc/<pid>/status`、`ps` 与独立 180 事件压测脚本（120 `LOCAL_CELERY` + 60 `RABBITMQ`）定位 4 个真实根因：
1. Supervisor 顶层导入 `celery_tasks`/`security`/`mail`（Web + Crypto + FastMail 占 ~`30 MiB`）且每 3s 探针新建 Kombu 连接；
2. `deliver_verification` 动态导入 `services.auth.security` 与 `fastapi_mail`（首次注册邮件永久拉入 `fastapi`/`starlette`/`jinja2`/`cryptography` 约 `+32 MiB`）；
3. `libs/bt_common/tracing.py` 顶层导入 `OTLPSpanExporter` 使不启用追踪的 Celery 子进程额外背负 `+14 MiB` `protobuf`/`requests`；
4. Celery 5 `--pool=threads` 配合 `--without-gossip --without-heartbeat` 导致 Kombu `Hub.fire_timers()` 默认 10s epoll 唤醒停顿。

通过拆出无依赖 `security_sync.py`、用标准库 `EmailMessage + aiosmtplib` 替代 Worker 邮件路径中的 `fastapi_mail`、延迟加载 OTel SDK、持久化守护线程 asyncio 循环（`pool_size=1, max_overflow=1`）、设置 `hub.timer.max_interval=0.05` + `--prefetch-multiplier=4` 与 `MALLOC_ARENA_MAX=2`：

| 指标 | 优化前（M4 实测 / 基线压测） | 优化后（M5-T1 无 OTel 压测） | 优化后（M5-T3 含 OTel + 20m 全量回归后） | 预算上限 |
|---|---:|---:|---:|---:|
| **`auth-worker` 稳态 RSS** | `188.3 MiB` (`84.1%`) | `146.9–150.3 MiB` (`67.1%`) | **`165.4 MiB` (`73.82%`)** | `224 MiB`（**未抬高**） |
| **`auth-worker` 峰值 RSS / 泄漏趋势** | `188.3 MiB` / 单调 `+2.1 MiB` 增长 (`VmPeak=585.2 MiB`) | `151.1 MiB` / 第 3 波后 `0 kB` 增长 (`VmPeak=248.3 MiB`) | `178.9 MiB` (`79.88%`，低于 `80%` 告警线，余量 `45.1 MiB`) | `224 MiB` |
| **180 事件排空耗时** | `106.72s`（~190ms/任务 + 2s 停顿） | **`37.34s`**（每 60 事件波次 `<1.5s`，8–13ms/任务） | 探针自愈 **`0.47s`** | — |
| **`auth_db` 连接占用** | 每次任务新建短连 | 峰值 `3` / 空闲 `2` | 空闲 **`2`** | `<= 6` |

### 5.2 全量回归后默认 13 容器 + 按需 4 观测容器资源实测

| 组别 / 容器 | 实测 RSS | 内存上限 | 占用比 | PG 连接数 |
|---|---:|---:|---:|---:|
| `auth-api` | `87.46 MiB` | `160 MiB` | `54.66%` | `auth_db: 2` |
| `catalog-api` | `83.88 MiB` | `160 MiB` | `52.42%` | `catalog_db: 2` |
| `inventory-api` | `81.81 MiB` | `160 MiB` | `51.13%` | `inventory_db: 3` |
| `order-api` | `76.20 MiB` | `160 MiB` | `47.62%` | `order_db: 6` |
| `auth-worker` | `165.40 MiB` | `224 MiB` | `73.82%` | （含入 `auth_db`） |
| `catalog-worker` | `79.18 MiB` | `144 MiB` | `54.99%` | （含入 `catalog_db`） |
| `inventory-worker` | `79.17 MiB` | `144 MiB` | `54.98%` | （含入 `inventory_db`） |
| `order-worker` | `80.96 MiB` | `144 MiB` | `56.23%` | （含入 `order_db`） |
| `rabbitmq` | `130.70 MiB` | `256 MiB` | `51.05%` | `0` |
| `postgres` | `65.37 MiB` | `320 MiB` | `20.43%` | 应用活跃合计 **`13 / 44` 池上限 / `150` max** |
| `gateway` (Nginx) | `12.71 MiB` | `64 MiB` | `19.85%` | `0` |
| `redis-critical` | `5.56 MiB` | `192 MiB` | `2.89%` | `0` |
| `redis-cache` | `8.48 MiB` | `96 MiB` | `8.84%` | `0` |
| **默认核心 13 容器合计（交付常驻态）** | **`956.88 MiB`** | **`2,240 MiB`** | **`42.7%`** | **`13 / 44 / 150`** |
| *按需 `--profile observability`（验毕已停止）* | *`282.29 MiB`* (`grafana 158.2` + `prometheus 74.7` + `otel 26.8` + `jaeger 22.6`) | *`896 MiB`* | *`31.5%`* | *`0`* |

- **WSL2 宿主机内存**：`2.5 GiB used / 6.6 GiB total`（**`4.1 GiB available`**，`4.6 MiB` swap）。
- **外部资产保护核验**：8 个 `adaptive-rag-*` 服务全部 `Up 39 hours (healthy)`；4 个 `booktrade-m5-verify_*` 卷完好无损；Windows 计划任务 `BookTrade-Demo = Disabled`、`WSL-Docker-Host = Running`；`/api/v1/flash-sales/capabilities` 返回 `{"test_purchases": false}`（默认 fail-closed）。

---

## 6. 全量回归与门禁汇总

- **BT3 全量连续无中断回归（17 容器含观测）**：`conda run -n booktrade python -m pytest -v tests/bt3/` → **`48 passed, 6 skipped, 0 failed in 1197.70s (19m 57s)`**（6 项跳过严格为已退役的 M2 `trade-api` 专属测试；覆盖 M1–M5 全部 48 项现役测试，含 10,000 次跨服务抢购验收、Jaeger/Prometheus/Grafana 观测及 8 组全链路故障矩阵）。
- **全量回归后线上双对账与队列核验**：
  - `services.inventory.projections_cli reconcile`：`{"ok": true}`（books `31/31`、sellers `94/94`，0 缺失/多余/不一致）。
  - `services.order.reconcile_cli reconcile`：`{"ok": true}`（audited orders `67`，`discrepancy_count=0`、`dangling_reservations_count=0`、`negative_stock_rows=0`、`flash_balance_violations=0`、`blocked_sagas=0`、`pending_settlements=0`）。
  - RabbitMQ `vhost=bt3` 全部 5 条业务队列 + 5 条 `*.dlq` 队列均 **`0` 积压**。
- **全部 5 条 Alembic 离线 SQL 链**：`alembic.ini` (`16,176` chars)、`services/auth/alembic.ini` (`2,977`)、`services/catalog/alembic.ini` (`5,039`)、`services/inventory/alembic.ini` (`8,834`)、`services/order/alembic.ini` (`6,351`) 全部通过。
- **单体无库及发布门禁单测**：`18 passed, 5 skipped`（`0.96s`）。
- **前端全门禁**：`npm run typecheck`（0 错）、`npm run lint`（0 错）、`npx vitest run`（**8 文件 / 39 passed**）、`npm run build`（`14.71s`）全绿。
- **静态检查与发布安全扫描**：`ruff check` 零错误；`scripts/validate_release.py` `{"passed": true, "errors": []}`；`scripts/release_check.py --history` 零凭据泄露。

---

## 7. 遗留风险与 BT3-M6 入口建议

### 7.1 已知边界与遗留风险
1. **物理单机共享基础设施 SPOF**：如 §4.2 所披露，PostgreSQL、Redis-Critical、RabbitMQ 与 Nginx 在 WSL2 单机下仍为单实例，高可用多副本需在生产多节点基础设施层（Patroni/PG HA、Redis Sentinel/Cluster、RabbitMQ Quorum Cluster、多节点 L7 LB）解决。
2. **默认压测未执行**：本阶段聚焦功能治理、可观测性与故障稳定性正确性，尚未执行单体 vs 微服务的正式 Locust 性能对照压测（保留在 `BT3-M6-T2` 授权后开展）。
3. **浏览器端全链路 UI 验收与独立演示迁移**：微服务端到端 Playwright 浏览器验证及独立演示数据迁入尚待 `BT3-M6-T1` 授权实施。

### 7.2 下一阶段（BT3-M6）建议入口
等待明确授权后进入 **BT3-M6**（当前累计 **18 / 21** 项 BT3 任务 `PASS`）：
- **BT3-M6-T1**：四服务完整前端 Playwright 浏览器端到端验收 + 独立微服务演示环境迁移（不动原 `BookTrade-Demo` 与 `booktrade-m5-verify_*` 卷）。
- **BT3-M6-T2**：单体 vs 微服务正式 Locust 性能对照矩阵与全量回归。
- **BT3-M6-T3**：README、独立微服务部署与运维手册更新及最终交付门禁验收。
