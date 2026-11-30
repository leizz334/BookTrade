# 本地演示运行手册

> 发布冻结后的实际 GitHub / CI / 服务状态以 [发布与关闭记录](../release/PUBLICATION.md) 为准。第 7 节保留的是 D5 当时的验收状态，不表示交付后服务仍在运行。

本手册针对固定 Worktree 中**已存在**的演示数据：300 本书、600 个商品、50 个账号、10 个抢购活动。不要重新采集、重置数据库、删除数据卷或修改已有 `.env`。演示互动会新增真实的演示订单，不是 Mock。

## 1. 环境与访问地址

- Windows + WSL2 `Ubuntu-24.04`，WSL 内 Docker Engine；Windows Python 使用 Conda `booktrade`。
- 沿用 Compose 项目 `booktrade-m5-verify` 的保留卷，但应用连接的是独立、非超级用户的 **`booktrade_demo` 数据库 / `booktrade_demo` 角色**，不是历史 `booktrade_test`。
- 私有配置：WSL `/home/panda/.booktrade-demo.env`，权限 `0600`，不进入 Git。`/home/panda/.booktrade-m5-verify.env` 仅供已有基础设施恢复，不用于演示业务写入。
- 前端与同源 API：<http://127.0.0.1:5181/>。
- 抢购列表：<http://127.0.0.1:5181/flash-sales>。
- Swagger：<http://127.0.0.1:5181/api/v1/docs>。
- 健康：<http://127.0.0.1:5181/health/ready>。
- 原保留代理入口 `18105` 仍可访问同一 Nginx/API；优先使用 `5181`，无须开放 PG/Redis。

## 2. 默认轻量模式：抢购关闭

在仓库根目录的 Windows PowerShell 执行：

```powershell
# 发布关闭时任务被禁用；恢复本机已有任务后启动。
Enable-ScheduledTask -TaskName 'BookTrade-Demo'
# 已安装则复用；不会覆盖别的同名计划任务。
.\scripts\demo.ps1 Start
.\scripts\demo.ps1 Status
.\scripts\demo.ps1 FlashOff
```

`BookTrade-Demo` 是当前用户的持久计划任务，运行前台 Compose 生命周期，而不是模型保活循环；用户登录后自动启动。`Start` 对已运行任务只检查就绪，不打断操作员已选的模式；`Stop` 再 `Start` 会回到默认轻量模式。

完全关闭且不在下次登录自动重启时，先运行 `Disable-ScheduledTask -TaskName 'BookTrade-Demo'`，再运行 `.\scripts\demo.ps1 Stop`。`Stop` 保留任务定义与全部数据卷，但单独使用它不会移除登录触发器；恢复时先 `Enable-ScheduledTask`，再 `Start`。若 `.ps1` 被执行策略阻止，可直接 `Start-ScheduledTask -TaskName 'BookTrade-Demo'` 启动，使用下文等价 WSL 命令进行维护，不修改执行策略。

本机共享 Docker 宿主现由单独授权的 `WSL-Docker-Host` 用户任务承载，与 BookTrade 解耦。停止 BookTrade 时不要禁用该共享任务或执行 WSL 全局关闭，否则可能中断其他项目；本轮发生过自动退出并已恢复，详见 [发布事件记录](../release/PUBLICATION.md)。

轻量模式：单个 FastAPI、静态 Vue/Nginx、PostgreSQL、critical/cache Redis、Celery Worker、单 Beat、Dispatcher；**不运行 Stream、Prometheus、Grafana、Observer**。从停止状态启动时显式关闭抢购，能力接口 `test_purchases=false`；页面保留真实活动信息与中文状态，但不允许提交。

启动仅检查迁移并执行现有幂等回放：SQL 已有行不更新，缓存 Redis 重启后只用 `NX` 补回缺失的模拟榜单成员，不覆盖实时分数、不延长已有过期时间。**这不是重新初始化。** 不需要为了使用已运行的演示重复运行 `prepare` 或 `seed`。

```powershell
# 仅停止本项目的应用及可选服务，保留全部命名卷。
.\scripts\demo.ps1 Stop
.\scripts\demo.ps1 Start
```

首次构建或本次代码更新后的操作员维护命令（WSL，固定仓库目录）：

```bash
npm --prefix frontend run build
bash scripts/demo.sh prepare
```

Windows 构建也可用 `npm.cmd --prefix frontend run build`。`prepare` 复用既有 Docker 构建缓存、校验已有私有配置、运行迁移；不会重采图书、重置密码或清空数据。

## 3. 抢购演示模式：独立开关，真实 Stream

先保证持久轻量任务正在运行，再执行：

```powershell
.\scripts\demo.ps1 FlashOn
.\scripts\demo.ps1 FlashCheck
# 演示结束后：
.\scripts\demo.ps1 FlashOff
```

若本机 PowerShell 执行策略禁止 `.ps1`，不要自动修改策略；可使用已运行的持久任务与以下等价 WSL 命令。等价 WSL 命令：

```bash
bash scripts/demo.sh flash-on
bash scripts/demo.sh flash-check
bash scripts/demo.sh flash-off
```

`flash-on` 仅以临时环境开关 `FLASH_SALE_DEMO_MODE=true` 重建 API、启动 `stream --watch`，然后用既有业务服务安排十个活动；不把开关写回私有 env，也不启用 `FLASH_SALE_TEST_MODE`。Nginx 随后重载，避免继续连接旧 API 地址。

应用门禁同时要求：

- `FLASH_SALE_TEST_MODE=false`；
- URL 中数据库与角色精确为 `booktrade_demo` / `booktrade_demo`；
- 内部 Compose 端点 `db:5432`、`redis-critical:6379/0`；
- Redis 前缀精确为 `booktrade:demo:`；无可覆盖连接目标的 URL 查询参数。

准备脚本还核对**实际 SQL 身份和角色权限**。普通开发库、生产库、远程端点、相近前缀或同时启用两个模式均不能通过演示门禁。原来的隔离测试模式约束保持不变。

`flash-off` 先让 API 禁止新抢购及抢购结果/模拟支付入口，再停止 Stream；未完成消息与原代次仍保留，重新开启后继续处理。若有待支付订单，先确认或取消，或依赖现有过期回收。不要为了消除 `UNKNOWN` 换幂等键、清队列或重建账本。

### 十个活动如何形成

准备脚本仅识别种子中已有的十个确定性活动 UID。第一次只给 `READY` 且无请求/订单证据、库存仍完整的活动安排窗口；后续不移动已开放活动的时间、不重置代次、不覆盖 Redis。

| 种子序号（从 0 起） | 首次安排 | 实现方式 |
|---|---|---|
| 0–3 | 进行中，窗口约七天 | 既有 `activate` 预热并开放 |
| 4–6 | 约 30 分钟、2 小时、1 天后开始 | 预热未来窗口；Lua 仍按服务端时间拒绝提前购买 |
| 7 | 已结束 | 既有关闭流程结算，剩余 2 件返普通库存 |
| 8–9 | 已售罄 | 四个独立演示买家真实受理 → Stream 落单 → 模拟支付 |

这是随真实时间推进的场景，不是永久冻结的状态；时间过后会自然开始/结束。脚本重放不会自动延长已开放活动，也不会重置买家的“一人一单”资格。初始安排与后续验收证据位于 `docs/demo-catalog/flash-prepared*.json`、`flash-reconciliation.json`。

取消后库存回到活动池，但**该买家仍不能在同一活动再次下单**。因此不同买家先后购买、取消时，活动历史订单总数可以大于配额；判断超卖看同时预留/已成交与库存守恒，不能拿历史取消订单数当作超卖。

## 4. 账号与浏览器演示步骤

| 用途 | 邮箱 | 用户名 |
|---|---|---|
| 普通买家 | `buyer@demo.booktrade.example.com` | `btbuyer` |
| 卖家 | `shop1@demo.booktrade.example.com` | `btshop1` |
| 其他买家 | `reader38@demo.booktrade.example.com` 等 | `bt_demo_38` 等 |

这些是显式标记的本地模拟账号，不是真人资料。共用演示密码保留在私有配置中，不写入 README、截图或验收 JSON。操作员在本机读取：

```powershell
wsl.exe -d Ubuntu-24.04 -u root -- sed -n 's/^BOOKTRADE_DEMO_PASSWORD=//p' /home/panda/.booktrade-demo.env
```

1. `FlashOn`，访问抢购列表；打开“抢购中”的活动，查看书名、作者、封面占位/可用封面、品相、原价、抢购价、优惠及活动库存。
2. 未登录时点“登录后抢购”，登录后回到原活动；每个买家每场限购一件，卖家不能买自己的商品。
3. 点“参与抢购”。`202` 只显示“已受理，正在处理，尚未确认落单”；Consumer 将订单写入 PostgreSQL 后才显示“抢购成功，订单已生成”。
4. 打开抢购订单，选择“模拟支付（测试）”，或在另一场活动中下单后“取消订单”→“确认取消”。这是本地模拟支付，不接真实支付服务。
5. 网络断开或刷新后保留原键、代次与金额。使用“重试原操作”或原结果页核实，不换新键盲买；结果轮询有界退避，超时可手动查询。
6. 最后 `FlashCheck` 对账，`FlashOff` 回到轻量模式。

验收已经使用 `btbuyer` 在序号 0/1 活动分别完成支付/取消，因此该账号不能再次参与这两场。序号 2/3 对该账号仍可用；也可换未参与对应活动的其他演示买家。不要删除验收订单来恢复资格。

## 5. 完整监控模式（按需，不是默认）

仅在内存充足且确实需要观测时启用。Windows 的持久任务先保持运行，WSL 在固定仓库目录执行：

```bash
dcmon() {
  docker compose -p booktrade-m5-verify \
    --env-file /home/panda/.booktrade-demo.env \
    -f compose.yml -f compose.demo.yml -f compose.demo-monitoring.yml \
    --profile monitoring "$@"
}
# 若正在演示抢购，先按第 3 节 FlashOff，再切换监控；这里仍保持抢购关闭。
dcmon up -d --no-build --no-deps --wait web observer prometheus grafana
dcmon exec -T proxy nginx -s reload
curl --fail http://127.0.0.1:19090/-/ready
```

监控端口以已有私有 env 的 `PROMETHEUS_PORT` / `GRAFANA_PORT` 为准；本机保留配置为 **19090 / 13000**。Grafana 使用已有私有管理员密码，不在文档中放明文。可选 overlay 只打开 API 指标并给监控进程设置内存上限；保留同一数据库、静态前端和单 API。不为了演示增加第二个 API 或改用旧测试库。

停止监控并恢复轻量 API（不删卷）：

```bash
dcmon stop observer prometheus grafana
# 按第 3 节 flash-off 使用原轻量 overlay 重建 API，恢复 metrics=false。
bash scripts/demo.sh flash-off
```

这组 overlay 已通过 Compose 配置校验；监控体系的真实抓取/故障验证见既有 M4/M5 证据。本次最终验收不以开启监控为常驻目标，也不声称重新执行了整套监控故障演练。

## 6. 验收与维护

```powershell
# 独立回归容器，不是演示容器；仅需要跑测试时启动。
conda run -n booktrade python scripts/demo_regression.py start
conda run -n booktrade python -m dotenv -f .env.test run -- python -m pytest -q
conda run -n booktrade python -m dotenv -f .env.test run -- python -m scripts.run_browser_qa
conda run -n booktrade python scripts/demo_regression.py stop

npm.cmd --prefix frontend run typecheck
npm.cmd --prefix frontend run lint
npm.cmd --prefix frontend test
npm.cmd --prefix frontend run build
# FlashOn 后，真实演示栈的浏览器/并发验收；保留已生成的订单和本地原操作记录。
node scripts/check_flash_demo_browser.mjs
.\scripts\demo.ps1 FlashCheck
```

`flash-check` 是静止点验收：十场活动 PG 配额/预留/成交/商品划拨差为 0；活动开放时 Redis 库存与 PG 一致，Stream `pending=0`、`lag=0`，无同活动同买家重复订单。刚取消订单后返库 Outbox 可能尚未消费，应等待实际完成再核对，而不是手工改账本。

查看日志：`wsl.exe -d Ubuntu-24.04 -u root -- bash /mnt/d/Code/fastapi/fastapi-beyond-CRUD/scripts/demo.sh logs`。只操作明确的项目/服务；不运行全局 Docker 清理、Redis FLUSH、数据库 reset 或 `down -v`。若 Redis 丢失或状态无法核实，沿用 [抢购恢复契约](flash-sales.md)，保留原消息与未知结果。

## 7. 本次 D5 验收结果与证据

- 后端全量：`d5-backend-regression.xml`，**182 passed / 0 failed / 0 skipped**，290.78 秒，3 个依赖弃用警告；包括既有 10,000 买家抢购正确性测试。本轮未重新测行覆盖率。
- 前端：typecheck、lint、build、OpenAPI parity 全部通过，Vitest **38 passed**。
- 原有隔离 Playwright：**6 passed**，45.2 秒，夹具与私有 Redis 命名空间已清理；见 `flash-playwright-summary.json`。
- 真实演示栈 Chromium：**9 项检查通过**，桌面 1440px / 手机 390px；商品与真实书目/商品 API 一致，登录、异步结果、真实 202 待处理、模拟支付、取消及原键重放通过；见 `flash-browser-acceptance.json` 和 `screenshots/flash-*.jpg`。
- 新鲜并发波次：8 买家 × 同键重复 3 次 = 24 请求；初始 2 件，确实形成 2 单，随后都取消，无重复落单。验收重复运行产生的历史取消订单保留，未删除以美化计数。
- 十场活动对账：PG 四类差异、Redis 库存差、Stream pending/lag、同活动同买家重复订单均为 **0**；见 `flash-reconciliation.json`。
- 300 本图书、600 商品、50 账号、500 书评、500 收藏及原 300 历史订单均保留；额外验收/演示订单真实落库。本次最终为 **245 已支付 / 67 已取消 / 0 待支付**，库存 **3655 + 245 已支付 = 3900 初始单位**，差额 0。
- 已执行 `conda run -n booktrade python scripts/demo_regression.py stop`：只停止 `booktrade-demo-regression` 两个容器，保留卷。真实 Stop→Start 后，原种子 SQL 列指纹、全部订单状态计数和库存均保持，其他项目容器运行状态/启动时间未变；见 `d5-runtime-verification.json`。
- 最终持久任务 Running、单 API 健康、前端/Swagger HTTP 200；**抢购默认关闭，Stream/监控停止**；真实浏览器确认商品仍展示但不能抢购，见 `flash-final-disabled-browser.json`。
- 可选完整监控 overlay 仅做配置校验，本轮没有重新启动并演练监控故障；不以旧 M4/M5 证据冒充新验收。

所有 JSON/XML 文件均位于仓库 `docs/demo-catalog/`。早期 `runtime-verification.json`、`backend-regression.xml` 和 D1–D4 截图保留为历史证据；最新交付以 `d5-*` 和 `flash-*` 为准。没有自动 push，没有数据库/Redis 清空或数据卷删除。
