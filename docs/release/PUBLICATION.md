# BookTrade 发布与环境关闭记录

日期：2026-11-30。授权范围仅为仓库规范化、GitHub main 发布与 BookTrade 专用运行环境关闭，不增加业务功能，不重新采集或压测。

> 当前为执行中的核验记录。只有实际命令与远程核验完成后，才将对应项标记为完成；D5 / M5 的旧结果不代表本次托管 CI 或当前服务状态。

## 发布基线

- 业务与演示验收基线：`a18e5046a2f82aff8ac240acdbe59ffb5329f3eb`。
- 仓库：<https://github.com/leizz334/fastapi-beyond-CRUD>；目标分支：`main`。
- 发布前 fetch 核实：远程 `main` 为当前成果的祖先，远程独有提交 0，本地业务提交领先 45；整合只能快进，不强制推送、不删除远程分支。
- 复用 [D5 182 项后端 / 38 项前端 / 6 项 Playwright / 9 项演示 Chromium 验收](../demo-catalog/d5-acceptance.json) 与 [M5 实验原始证据](../performance/BT2-M5.md)。本次不重跑完整业务回归、浏览器交易或性能实验。

## 发布检查

- README：项目定位、核心功能、技术栈、Mermaid 架构、业务流程、真实截图、带边界的性能结果、环境配置、启动 / 导入 / 停止方式及目录结构。
- 配置：示例密钥留空；两种抢购开关均默认关闭；完善本地文件排除与开发依赖，不更改私有配置和已验收业务逻辑。
- CI：最小只读权限、第三方 Action 固定提交；自动运行发布 / 后端门禁冒烟与前端检查。真实 PG / Redis 全量回归单独设为手动触发，避免本次文档整理重复运行 182 项。
- 安全：检查工作树、暂存区及全部 HEAD 可达历史中的令牌特征和实际本地私密值（包含连接串密码）；输出只含位置与类别，不含敏感值。扫描有边界，不等于完整漏洞审计。
- README 使用已有真实截图，人工检查公开画面；不将私有环境、账号密码、数据库、日志、缓存或构建产物加入提交。

实际结果与远程核验：待完成。

## 环境关闭与保留

待完成：禁止新抢购，禁用并停止 `BookTrade-Demo` 计划任务，停止 BookTrade 专用 Compose 服务，核对遗留测试容器、进程及端口。

保留演示数据库、所有命名数据卷、私有 env 和启动脚本；不执行卷删除、数据库清空、Redis FLUSH 或 WSL 全局关闭。其他项目服务不在关闭范围内。

## 重新启动（本机固定 Worktree）

Windows PowerShell 在仓库根目录执行：

```powershell
Enable-ScheduledTask -TaskName 'BookTrade-Demo'
.\scripts\demo.ps1 Start
.\scripts\demo.ps1 Status
```

浏览器：<http://127.0.0.1:5181/>。默认抢购关闭，不重置或重新采集数据。若 PowerShell 执行策略禁止 `.ps1`，不改变策略，使用已注册任务：

```powershell
Enable-ScheduledTask -TaskName 'BookTrade-Demo'
Start-ScheduledTask -TaskName 'BookTrade-Demo'
Get-ScheduledTask -TaskName 'BookTrade-Demo' | Select-Object TaskName,State
Invoke-RestMethod http://127.0.0.1:5181/health/ready
```

首次启动后稍候再查健康。详细维护、私有凭据本机读取与可选抢购演示见 [演示手册](../operations/demo.md)。
