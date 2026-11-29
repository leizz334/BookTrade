# BT2-M5 性能与正确性实测

## 条件与口径

- 同一台 Windows 11 / WSL2，AMD Ryzen 7 6800H（8 核 16 线程），Conda `booktrade` Python 3.11，真实 PostgreSQL 16、Redis 7，Locust 2.37.14。所有流量只访问本地隔离测试目标；不同对照组使用相同规格的合成数据。原始实测保留在 [`m5-raw/`](m5-raw/)；表内取 **3 次独立实验结果的中位数**，不是合并请求重新计算的分位数。
- 读实验使用 2,000 本书，持续场景 12 或 24 个 Locust 用户、每次 4 秒，冷热点场景每次 24 个并发请求。M0 从 `5a52be6` 的 Git 归档启动，没有切换工作树，也没有回退数据库；M0 和 M5 使用同一兼容的隔离物理表。Redis 故障对照仅把详情缓存指向未监听的本地端口，认证 Redis 保持正常。
- `RPS` 是 HTTP 完成速率；在有拒绝的场景同时报告成功比例。预期售罄 409、背压 503 和意外传输/业务错误分别计数，不把拒绝响应当作业务成功。`peak` 是应用 SQL 检测点采样到的 checkout 峰值，并非连续的系统连接数。

## 读取、缓存治理与故障回源

| 场景 | RPS | p50 / p95 / p99 (ms) | SELECT / 请求 | 三次峰值的最大值 |
|---|---:|---:|---:|---:|
| M0 热缓存 | 220.69 | 17 / 35 / 120 | 0 | 0 |
| M0 PG 直读 | 86.63 | 57 / 320 / 520 | 3 | 12 |
| M5 热缓存 | 202.69 | 21 / 42 / 110 | 0 | 0 |
| M5 PG 直读 | 51.93 | 170 / 350 / 620 | 3 | 10 |
| M5 冷热点、有租约 | 180.32 | 110 / 120 / 120 | 0.125 | 1 |
| M5 冷热点、无租约 | 214.31 | 69 / 96 / 100 | 0.875 | 4 |
| M5 Cache Redis 故障、有界 | 106.87 | 140 / 570 / 740 | 0.674 | 4 |
| M5 Cache Redis 故障、无详情预算 | 48.18 | 430 / 950 / 960 | 3 | 10 |

热缓存稳态无 SQL；M5 相比同版本直读更快，但两种 M5 读取都**没有**超过各自 M0 对照。版本差异含限额、数据库侧超时与额外观测等因素，不能用此试验将回归归因到单一变更。冷热点使用租约为 72/72 次 200，无锁为 22/72 次 200，其他 50 次为预期 503；无锁的中位 HTTP RPS 较高，主要不能解释为更多成功读取。故障中有界回源 257/1,074 次 200（23.9%），817 次 503；无详情预算为 496/496 次 200，但数据库连接峰值和尾延迟更高。无详情预算的控制组仍有通用 PG 池，不代表无限资源。Locust 意外失败数均为 0。

## SQL

[`transaction_sql.py`](../../benchmarks/transaction_sql.py) 在实际 PostgreSQL 中复制表至会话临时表，每张表 100,000 行；每次实验 5 个 EXPLAIN (ANALYZE, BUFFERS) 样本。Outbox 通用计划参数化谓词与固定状态谓词，同结果：三次旧谓词中位数 **24.238 / 34.430 / 34.095 ms**，使用已有部分索引为 **0.065 / 0.113 / 0.130 ms**。查询形状/缓冲读数见 `m5-raw/sql/`，不将强制通用计划的收益推广到所有查询。

## 抢购：同步 PG 与异步 Redis

每次 **1,000 个合格买家、24 个在途客户端、100 件配额**，每个买家一次操作；两条路径使用同一价格与库存规则。两组每次都落 100 单、900 次售罄、对账差异 0。100 份配额的独立 10,000 请求正确性测试另见全量回归，**不是 10,000 并发**。

| 对照 | 入口 QPS | 实际订单 TPS | HTTP p50 / p95 / p99 (ms) | 提交可见端到端 p50 / p95 / p99 (ms) | 每轮 API SELECT | 采样峰值 PG 连接 / 积压 |
|---|---:|---:|---:|---:|---:|---:|
| PG 同步 | 50.87 | 35.40 | 445.52 / 628.71 / 773.89 | 628.09 / 921.56 / 1,025.03 | 9,000 | 12 / 不适用 |
| Lua + Stream | 67.46 | 31.42 | 327.22 / 516.57 / 702.00 | 1,078.10 / 1,546.50 / 1,582.04 | 3,000 | 12 / 48 |

订单 TPS = 实际新订单数 /（从开始发请求至最后一笔提交首次被采样看到的时间）。查询采样间隔约 50 ms 加查询耗时，端到端是上界估计。PG SELECT 栏只计 API，不含消费者和采样器；整库统计增量一并保留。**异步提升入口处理速度，但该样本的实际落单 TPS 和端到端延迟不占优。** Stream 在最后入站附近已处理完；最终积压 0，清空时间的采样粒度不支持毫秒级结论。

## 消息：直投与 Outbox

3 次实测均用真实 Redis/Celery 消费同一缓存删除处理器。正常路径中位数：直投 **28.678 ms**，Outbox **232.233 ms**（含 PostgreSQL 持久回执）。在业务提交后、发布前注入停点，直投三次均未恢复删除；Outbox 三次恢复完成。后者人为将失败领取租约设为到期以测试重领，**249.649 ms 不是生产故障恢复时间**。真实停服务、Broker 重启和消费恢复单独验收，见运维记录。

## Nginx 单 / 双实例

同一隔离 Compose 数据库与 Redis、同一 Nginx 入口、2,000 本书、12 个 Locust 用户、200 ms 用户等待、每轮 5 秒；预热同一本书，交替运行三对试验。全部返回 200。原始 `topology/pg-pool-samples.json` 记录覆盖启动及请求窗口的 51 个聚合签出样本，最大值 1；这并非连接池容量或瞬时最大值。

| Nginx 后 API 数量 | RPS 中位数 | p50 / p95 / p99 (ms) |
|---|---:|---:|
| 1 | 56.44 | 14 / 40 / 52 |
| 2 | 57.66 | 9 / 20 / 45 |

双副本在此小样本延迟较低，吞吐相近。本轮不饱和，不支持容量倍增或生产 HA 结论。

## 复现

在仓库根目录、已配置的隔离 `.env.test` 及专用 `booktrade` 环境中执行。每次指定一个**新的**输出目录；不要两组并行跑在同一台机器。安装 `benchmarks/requirements.txt` 的 Locust，或将 `BOOKTRADE_LOCUST_SITE` 指向已有的独立 Locust 安装。运行脚本会创建、使用并清理自己的测试数据，不降级数据库。

```bash
conda run -n booktrade python -m dotenv -f .env.test run -- python -m benchmarks.release_read --output results/read
conda run -n booktrade python -m dotenv -f .env.test run -- python -m benchmarks.release_flash --output results/flash
conda run -n booktrade python -m dotenv -f .env.test run -- python -m benchmarks.release_outbox --output results/outbox
mkdir -p results/sql
for n in 1 2 3; do
  conda run -n booktrade python -m dotenv -f .env.test run -- python -m benchmarks.transaction_sql --output results/sql/trial-$n.json
done
```

使用 [隔离 Compose 文件](../operations/deployment.md) 启用 `monitoring` 与 `flash-test`，项目名 `booktrade-m5-verify`，配置存放于 WSL `/tmp/booktrade-m5-verify.env`，HTTP 端口 18105。使用与现有栈不重叠的 `PROXY_SUBNET/PROXY_ADDRESS/PROXY_DYNAMIC_RANGE`。Windows Git Bash（防止参数路径被转换）：

```bash
MSYS_NO_PATHCONV=1 conda run -n booktrade python -m dotenv -f .env.test run -- python -m benchmarks.release_topology --project booktrade-m5-verify --env-file /tmp/booktrade-m5-verify.env --host http://127.0.0.1:18105 --output results/topology
```

WSL 中复测真实故障：`sh scripts/compose_fault_smoke.sh booktrade-m5-verify /tmp/booktrade-m5-verify.env`。终止仅此隔离项目，不删除具名卷。浏览器验收：`conda run -n booktrade python -m dotenv -f .env.test run -- python -m scripts.run_browser_qa`。

## 发布栈故障复测

新命名 Compose 栈由空库迁移至 `e27f10010005`。真实指标验证 Prometheus 抓取两个 API、Grafana 加载 18 个面板且查回 3 笔 Stream 落单。关键 Redis 重启后，最终复测 **16 秒**内由真实新探针和新 Outbox 记录确认恢复，本次正常重连，守护没有重启子进程；M4 的两次守护介入见[可观测记录](../operations/observability.md)。故障时 PostgreSQL 和缓存、关键 Redis 的历史状态确实降至 0；缓存掉线触发 `SharedDependencyDown`，Outbox 重试最终完成；停一个 API 时另一副本提供服务。连续故障初次联跑遇到重启后旧认证连接的暂时性 503（认证保持拒绝，未放开）；清理并独立重启本隔离项目的 API 后复测 Stream，实际积压 3 条，旧 PEL 与重复消息清空，仍仅落 3 单，库存对账 0。失败与后续复测的原始服务输出分别保存在 `m5-raw/compose-*.txt`（仅移除终端编码噪音）。

## 回归与覆盖率

最终脱离演练栈独立复测：后端 **152 passed**、3 个既有依赖弃用警告、398.97 秒，包含 10,000 请求与权限、支付、取消、故障恢复。`src` 生产代码行覆盖率 **81.00%**（2,758 / 3,405，排除测试文件），原始数据见 `m5-raw/backend-coverage.json`。并行初跑曾有一项冷缓存墙钟用时断言失败；未改该断言，停止演练栈后全量通过。前端真实 Playwright 6 项、Vitest 22 项、构建、类型检查与 Lint 均通过；Alembic 离线从 base 生成成功，在线 head 一致。只执行本地验证，未触发托管 CI。

```bash
conda run -n booktrade python -m dotenv -f .env.test run -- python -m coverage run --source=src --omit='*/src/tests/*' -m pytest -q
conda run -n booktrade python -m coverage report
```
