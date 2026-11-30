# BookTrade 发布与环境关闭记录

日期：2026-11-30。本轮仅完成仓库规范化、GitHub main 发布与 BookTrade 专用运行环境关闭；未增加业务功能、重新采集数据或重复完整性能实验。

## GitHub 发布

- 仓库：<https://github.com/leizz334/fastapi-beyond-CRUD>；最终分支：`main`。
- 已验收业务基线：`a18e5046a2f82aff8ac240acdbe59ffb5329f3eb`。
- 发布前 fetch 确认：远程 `main` 无独有提交，是业务成果的祖先；45 个业务提交及发布整理提交通过 **fast-forward + 普通 push** 整合，未覆盖历史、未 force-push、未删除远程分支。
- `f086d9f`：README、示例配置、忽略规则、开发依赖、CI 与发布检查规范化；`d3e3f19`：安全扫描与核验凭据。
- 首次远程核验提交：`d3e3f191294b0291a0198003a606ed157c0b4664`，当时本地 / 远程 main 完全一致。随后追加本交付记录；最终 SHA 以包含本记录的 `main` 头提交和最终交付回复为准，可用 `git rev-parse HEAD` 与 `git ls-remote origin refs/heads/main` 再核对。
- Description 已改为 BookTrade 交易后端定位；已设置 FastAPI、Vue 3、PostgreSQL、Redis、Celery、Outbox、幂等、Compose、观测和测试相关 Topics。默认分支仍为 `main`。
- 未额外创建未请求的 Tag、GitHub Release 或公共部署；保留有效 Git 作者历史，未新增覆盖全部历史素材的统一许可证。

## README 与仓库规范化

- README 已覆盖项目定位、核心功能、技术栈、Mermaid 架构、交易 / 抢购 / Outbox / 缓存流程、目录结构，以及环境配置、快速启动、已有演示快照导入和安全停止方式。
- 使用已有真实 Chromium 截图：主页、书目商城、商品详情、抢购、已支付订单，共 5 张；不公开密码或真实用户凭据。保留桌面 / 移动和历史实验必要证据，不进行无意义目录重构。
- 性能数据明确区分 HTTP 入口 QPS 与真实订单 TPS，保留异步路径 TPS 更低、端到端更慢的实测结果；不把 10,000 请求写成 10,000 并发，不把历史覆盖率当成最新值。
- `.env.example` / `.env.compose.example` 秘密留空，两种抢购模式均默认关闭；前端示例端点与通用 Compose 一致。完善数据库文件、临时结果、PID 和私有工具配置的排除规则。
- Python 开发依赖显式固定；保留已验收运行依赖和前端锁文件。Dockerfile / Compose 原有隔离拓扑、数据卷及私有配置不重构、不替换。
- 新增只读权限、Action 固定完整 SHA 的自动 CI；真实 PG / Redis 全量回归单独设为手动触发。

## 实际测试与安全核验

| 本轮检查 | 实际结果 |
|---|---|
| README 本地目标 / 图片 | 21 个目标有效，5 张截图签名有效 |
| 发布 / 扫描器单元检查 | 12 passed |
| 无数据库抢购隔离门禁冒烟 | 13 passed，2 个既有依赖弃用警告 |
| Alembic 离线迁移 | base 至 `f620a0010007` 生成成功；未修改任何数据库 |
| Compose | 通用、演示、演示 + 监控、独立回归四种配置组合均校验通过；未因此启动测试服务 |
| 前端 | Vitest 38 passed；typecheck / lint / build 通过 |
| Ruff / Git patch hygiene | 通过，仅检查本轮新增发布工具和测试 |
| 历史与私密值检查 | 工作树、暂存区、完整 HEAD 可达历史无扫描发现；检查令牌特征及 19 种真实私密值 / 编码变体，包括 DSN 密码 |
| GitHub README | API 返回渲染 HTML；真实 Chromium 确认 Mermaid 已渲染为 flowchart、6 张图片（含徽章）均解码，桌面无横向溢出 |
| GitHub 图片 | 5 张截图均 HTTP 200，字节与本地一致，Git blob SHA 一致 |
| 托管 CI | `d3e3f19` 的 Frontend、Release and backend smoke 两项 Job 均 success |

托管证据：[CI run 46384662012](https://github.com/leizz334/fastapi-beyond-CRUD/actions/runs/46384662012)，[远程核验 JSON](github-verification.json)，[安全检查点](security-scan.json)。关闭交付提交还会触发同一自动 CI；其最终状态以仓库 Actions 的最新 main 记录和最终交付回复为准，不用旧 run 冒充新提交结果。

完整后端 **182 passed / 0 skipped**、既有 Playwright **6 passed** 和真实演示 Chromium **9 项**，复用 [D5 已验收证据](../demo-catalog/d5-acceptance.json)，不声称本轮重跑。完整性能实验复用 [M5 报告与原始记录](../performance/BT2-M5.md)。本轮没有重新测覆盖率。

扫描覆盖有边界：没有发现不等于绝不存在未知凭据或依赖漏洞；模式 / 已知私密值扫描不能代替图片人工检查、代码审计和完整供应链安全评估。没有将私有 env、演示密码、数据库、日志、缓存、构建产物或无关未跟踪用户文件加入发布提交。

## BookTrade 环境关闭

- 停止前能力接口已经返回 `test_purchases=false`，因此无需重建 API；原两种模式默认关闭设置不变。
- `BookTrade-Demo` **Disabled / Enabled=false**，已停止，不会因下次登录自动重新启动。
- 本项目静态 Vue / Nginx、FastAPI、Celery Worker、Beat、Outbox Dispatcher、Stream、Observer、Prometheus、Grafana、演示 PostgreSQL / Redis 均已停止；历史 M3 / M4 与独立回归容器也无运行实例。
- 本项目 Windows 进程与已知端口已检查，无遗留服务监听；不把其他项目的端口当成 BookTrade 端口关闭。
- 所有原命名卷和容器卷映射保留；Windows 私有 env 内容哈希未变，WSL 私有 env 内容及权限未变；启动脚本保留。没有删除卷、清库、Redis FLUSH 或全局 Docker 清理。

### 共享 WSL 宿主事件（明确披露）

关闭 BookTrade 唯一的前台计划任务后，WSL 自动退出，导致原先运行的其他项目 8 个容器短暂中断。没有向这些容器发送停止命令；再次进入 WSL 时，它们依原有 restart policy 自动恢复。**因此不能声称其他项目从未受影响。**

发现后已明确征求并获得操作员授权，创建独立用户任务 **`WSL-Docker-Host`**，用只读 Docker 容器事件流承载共享宿主生命周期，不启动 BookTrade 或任何额外业务容器，不修改全局 WSL 配置，也不更改其他项目容器配置。最终核验：该共享任务 Running，原 8 个其他项目容器均 Running / Healthy；BookTrade 任务继续 Disabled，所有 BookTrade 容器保持停止。

该共享任务不是 BookTrade 依赖服务的遗留进程，不应随 BookTrade 一起关闭；如以后不再需要共享 WSL，应先确认其他项目使用情况，再由操作员另行管理。

详细关闭与保留核验：[shutdown-verification.json](shutdown-verification.json)。

## 后续重新启动

在本机固定 Worktree 的 Windows PowerShell 中：

```powershell
Enable-ScheduledTask -TaskName 'BookTrade-Demo'
.\scripts\demo.ps1 Start
.\scripts\demo.ps1 Status
```

如果本机执行策略不允许 `.ps1`，不修改或绕过策略，直接使用已保留的任务：

```powershell
Enable-ScheduledTask -TaskName 'BookTrade-Demo'
Start-ScheduledTask -TaskName 'BookTrade-Demo'
Get-ScheduledTask -TaskName 'BookTrade-Demo' | Select-Object TaskName,State
# 初次启动需等待服务就绪，再执行：
Invoke-RestMethod http://127.0.0.1:5181/health/ready
```

浏览器：<http://127.0.0.1:5181/>。默认抢购关闭，已有数据不重置、不重新采集。可选 `FlashOn / FlashCheck / FlashOff`、独立回归、数据补缺与恢复边界见 [演示手册](../operations/demo.md)。

再次停止时：先 `FlashOff`（若曾启用），再 `Disable-ScheduledTask -TaskName 'BookTrade-Demo'`、`.\scripts\demo.ps1 Stop`；不要停止共享宿主任务来关闭 BookTrade。

## 遗留状态与开发边界

- 本机可选 Jupyter 工具的 `pip check` 报告 `ipykernel` 缺少 `psutil`、`jupyter-core` 缺少 `platformdirs`。这些不属于本项目声明的运行依赖；未擅自调整无关环境包。应用相关测试和干净托管 CI 均通过，但不将本机整个环境描述为零依赖问题。
- 发布相关已跟踪文件会全部提交并推送；原有 5 组无关未跟踪用户文件 / 目录原样保留、不删除、不加入发布，故不将工作树描述为完全空白。
- 本轮 BookTrade 开发正式结束，不自动开始新业务阶段。后续仅在新的明确授权下继续。
