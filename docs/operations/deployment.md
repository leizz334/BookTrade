# BookTrade 部署与运维手册

本手册覆盖 **BT3 四服务微服务架构**（推荐主栈）与保留的 **模块化单体架构** 的本地/WSL2 Docker Compose 部署、独立演示栈恢复、按需监控、水平扩缩容、数据对账与优雅停机流程。

---

## 1. 环境准备与安全原则

- **运行环境**：Linux 或 Windows + WSL2（`Ubuntu-24.04`）内置 Docker Engine + Docker Compose v2；宿主机工具脚本使用 Python 3.11（Conda 环境 `booktrade`）与 Node.js 22。
- **密钥与配置隔离**：
  - 仓库内的 `.env.example`、`.env.compose.example` 与 `deploy/bt3/.env.bt3.example` 仅作字段模板，**严禁填入真实密码或私钥**。
  - 微服务栈私有运行密钥保存在 WSL `/home/panda/.booktrade-bt3.env`（`0600`）与 `/home/panda/.booktrade-bt3-keys/`（Ed25519 PEM 密钥对，私钥仅挂载至 `auth-api` 容器，其余服务仅挂载只读公钥）。
  - 抢购开关 `FLASH_SALE_TEST_MODE` 与 `FLASH_SALE_DEMO_MODE` 默认必须保持 `false`。
- **数据安全**：停机一律使用 `stop` 命令保留命名卷，**禁止执行 `docker compose down -v`、`docker system prune` 或 Redis `FLUSHDB`/`FLUSHALL`**。

---

## 2. BT3 四服务标准栈部署（`booktrade-bt3`）

标准微服务栈由 [`deploy/bt3/compose.bt3.yml`](../../deploy/bt3/compose.bt3.yml) 编排，仅通过 Nginx 网关向宿主机回环网卡暴露 `127.0.0.1:18180`；PostgreSQL、双 Redis 与 RabbitMQ 均位于内部隔离网络 `bt3_internal`，不公开宿主机端口。

### 2.1 初始化、构建与启动

```powershell
# 1. 自动生成（若不存在）WSL 私有环境变量与 Ed25519 公私钥，并校验 Compose 语法
conda run -n booktrade python scripts/bt3_stack.py config

# 2. 顺序构建四个微服务镜像（避免并发构建耗尽 WSL2 内存）
conda run -n booktrade python scripts/bt3_stack.py build

# 3. 启动全部基础设施、一次性 Alembic 迁移及 4×API + 4×Worker（共 13 个常驻容器）
conda run -n booktrade python scripts/bt3_stack.py up

# 4. 查看容器状态、CPU/RSS 资源水位与 PostgreSQL 连接池分布
conda run -n booktrade python scripts/bt3_stack.py status
conda run -n booktrade python scripts/bt3_stack.py stats
conda run -n booktrade python scripts/bt3_stack.py pg-connections
```

启动依赖顺序由 Compose 健康检查严格编排：
1. `postgres`（`init-databases.sh` 初始化 `auth_db`、`catalog_db`、`inventory_db`、`order_db` 四个独立库与最小权限角色，`max_connections=150`）、`redis-critical`（`noeviction` + AOF）、`redis-cache`（`allkeys-lru`）与 `rabbitmq`（`nc -z 127.0.0.1 5672` 轻量探针）先行就绪。
2. `auth-migrate`、`catalog-migrate`、`inventory-migrate`、`order-migrate` 四个一次性容器分别执行各自服务的 Alembic `upgrade head`。
3. 迁移成功（`service_completed_successfully`）后启动 `auth-api`、`catalog-api`、`inventory-api`、`order-api`、`gateway` 及四个后台 Worker。

### 2.2 健康探针与热点服务独立扩容

网关自身探针与下游单服务探针严格解耦，避免单服务故障导致整站被误判下线：

```powershell
curl.exe --fail http://127.0.0.1:18180/health/live
curl.exe --fail http://127.0.0.1:18180/health/ready
curl.exe --fail http://127.0.0.1:18180/health/services/auth/ready
curl.exe --fail http://127.0.0.1:18180/health/services/catalog/ready
curl.exe --fail http://127.0.0.1:18180/health/services/inventory/ready
curl.exe --fail http://127.0.0.1:18180/health/services/order/ready
```

针对读热点或交易热点进行单服务定向扩容（Nginx `1.28` `resolve` 动态发现新副本 IP，无需重启网关）：

```bash
# 在 WSL 仓库目录内仅将 catalog-api 扩容至 2 副本（实测读热点吞吐 +80.8%）
docker compose -p booktrade-bt3 --env-file /home/panda/.booktrade-bt3.env \
  -f deploy/bt3/compose.bt3.yml up -d --wait --scale catalog-api=2 catalog-api
```

> **连接池预算**：默认 `1×` 拓扑下应用连接池上限之和为 `44`（4 个 API 各 `4+4=8`，4 个 Worker 各 `2+1=3`），远低于 PostgreSQL `max_connections=150`。扩容 API 副本前需确认总池上限不超过 `120`。

### 2.3 按需启用可观测性栈（OpenTelemetry / Jaeger / Prometheus / Grafana）

可观测性组件归入 `observability` Profile，日常默认关闭以节省约 `210 MiB` 内存；应用侧 OTLP 导出采用 Fail-Open 策略，未启动 Collector 时不会阻塞任何业务请求：

```powershell
# 启动 otel-collector、jaeger、prometheus 与 grafana
conda run -n booktrade python scripts/bt3_stack.py --profile observability up

# 访问入口（仅绑定宿主机 127.0.0.1）：
# - Jaeger UI:      http://127.0.0.1:16686
# - Prometheus UI:  http://127.0.0.1:19090
# - Grafana 大盘:   http://127.0.0.1:13000  (Dashboard UID: booktrade-bt3-ops)
```

---

## 3. 独立微服务演示环境与只读快照迁移（`booktrade-bt3-demo`）

[`deploy/bt3/compose.bt3-demo.yml`](../../deploy/bt3/compose.bt3-demo.yml) 在基础栈之上叠加 Nginx 静态前端托管（`127.0.0.1:5182`）、独立命名卷、独立子网（`172.30.84.0/24`）与独立 Redis 前缀（`booktrade:bt3:demo:`），与原单体演示栈完全隔离：

```powershell
# 1. 构建前端产物并启动独立微服务演示环境
npm.cmd --prefix frontend run build
conda run -n booktrade python scripts/bt3_demo.py up

# 2. 从原单体 booktrade_demo 执行 REPEATABLE READ READ ONLY 快照迁移与五维对账（幂等零覆盖）
conda run -n booktrade python scripts/bt3_demo.py migrate

# 3. 状态检查与日常恢复
conda run -n booktrade python scripts/bt3_demo.py status
conda run -n booktrade python scripts/bt3_demo.py restore

# 4. 显式开启 / 关闭隔离演示栈的限时抢购模式（验收完毕务必执行 flash-off）
conda run -n booktrade python scripts/bt3_demo.py flash-on
conda run -n booktrade python scripts/bt3_demo.py flash-off

# 5. 按需启停演示栈监控组件与安全停机
conda run -n booktrade python scripts/bt3_demo.py observability-up
conda run -n booktrade python scripts/bt3_demo.py observability-stop
conda run -n booktrade python scripts/bt3_demo.py stop
```

---

## 4. 跨服务对账、投影重建与死信重放运维

### 4.1 读投影对账与在线安全重建

当怀疑 `inventory_db` 的书目/卖家读投影滞后或失步时，运行 `projections_cli`：

```bash
# 仅对账（零写入，一致返回 exit 0 与 {"ok": true}，不一致返回 exit 1）
docker exec booktrade-bt3-inventory-worker-1 python -m services.inventory.projections_cli reconcile

# 游标分页在线重建（保留单调版本号防回退与 deletion_barrier 墓碑防复活）
docker exec booktrade-bt3-inventory-worker-1 python -m services.inventory.projections_cli rebuild
```

### 4.2 订单 Saga 与库存守恒对账及补偿重驱

```bash
# 跨服务只读对账（通过内部 HMAC 接口核对 Order <-> Inventory 预留账本、金额与活动配额守恒）
docker exec booktrade-bt3-order-worker-1 python -m services.order.reconcile_cli reconcile

# 对超时卡在 PENDING_COMMIT / PENDING_RELEASE 的结算任务执行受控重驱
docker exec booktrade-bt3-order-worker-1 python -m services.order.reconcile_cli repair
```

### 4.3 Outbox `FAILED` 事件与 RabbitMQ `*.dlq` 授权重放

`libs/bt_common/messaging.py` 提供保留原始 `message_id` 并重置 `x-bt3-retry=0`、附带审计头（`x-bt3-replayed-by`、`x-bt3-replay-reason`）的授权重放工具函数 `replay_failed_outbox_event(...)` 与 `replay_dlq_messages(...)`；修复下游缺陷后再执行重放，严禁直接清空 DLQ。

---

## 5. 原模块化单体部署入口（保留对照与历史演示）

仓库根目录的 `compose.yml`、`compose.demo.yml` 与 `scripts/demo.ps1` 原样保留，供单体对照实验与历史 `booktrade_demo`（端口 `127.0.0.1:5181` / `18080`）使用：

```bash
# 通用单体 Compose 启动（WSL 内执行，先从 .env.compose.example 创建私有 .env.compose.local）
docker compose -p booktrade-local --env-file .env.compose.local up --build --wait
curl --fail http://127.0.0.1:18080/health/ready
docker compose -p booktrade-local --env-file .env.compose.local --profile monitoring stop
```

本机保留的单体演示栈（`booktrade_demo`，端口 `127.0.0.1:5181`）可使用 `.\scripts\demo.ps1 Start|Status|FlashOn|FlashOff|Stop` 或 WSL `bash scripts/demo.sh` 维护；内置模拟演示账号（买家 `buyer@demo.booktrade.example.com`、卖家 `shop1@demo.booktrade.example.com`）密码仅保存于 WSL 私有环境文件中，不进入代码仓库。所有 Worker 与 API 容器均配置 `init: true`、`stop_grace_period: 30s` 与 `SIGTERM` 优雅排空（完成当前在途事务与 ACK 后退出，禁止使用 `docker kill` 强杀正常停机容器）。
