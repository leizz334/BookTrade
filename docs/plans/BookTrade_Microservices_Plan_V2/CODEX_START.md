# Codex 启动与恢复指令（BT3 V2.0）

## 首次启动（BT3-M0）

读取根目录 `AGENTS.md` 及 `docs/plans/BookTrade_Microservices_Plan_V2/` 下的：
- `BOOKTRADE_MICROSERVICES_MASTER_PLAN_V2.md`
- `MICROSERVICE_TRANSACTION_CONTRACT_V2.md`
- `BOOKTRADE_BT3_FEATURE_LIST_SEED_V2.json`

以固定工作区 `D:\Code\fastapi\fastapi-beyond-CRUD` 为准，复用 Conda `booktrade`、Windows + WSL2 (`Ubuntu-24.04`) + Docker Engine。

本次仅授权 **`BT3-M0`**：
1. 核实单体发布基线 `47f063fbd25d38f632bd9702ff94d8e5803613dd`，保留已发布的 `main` 分支，基于该基线创建 `microservices` 分支。
2. 将 V2.0 种子的 7 个里程碑与 21 项任务增量合入既有 `feature-list.json`（保留 `BT2`、`DEMO-CATALOG`、`RELEASE-FREEZE` 全部历史记录与状态，新增授权仅包含 `BT3-M0`）。
3. 完成 `BT3-M0-T1`（代码/路由/ORM/外键/Redis/异步链路与 WSL2 实测环境审计，复用隔离回归容器完成真实冒烟与回归核验后安全停止回归容器）与 `BT3-M0-T2`（冻结四服务所有权矩阵、读投影、删书屏障、双通道 Outbox/Inbox、普通下单同步预留+异常 202、支付 Pivot 事务、非对称分级鉴权、路由修正及 WSL2/PG 资源连接池预算 ADR）。
4. 每完成一项任务执行秘密与配置检查、提交 Git（含任务 ID），更新 `feature-list.json` 与 `progress.txt`。

严格遵守约束：不新建 Worktree，不覆盖私有 `.env`，不触碰原 `BookTrade-Demo` 及共享宿主上的 `adaptive-rag-*` 容器与 `WSL-Docker-Host` 任务，不运行全量 Locust 压测，未经授权不得进入 `BT3-M1` 或执行 `git push`。`BT3-M0` 完成后立即停止并汇报。

## 跨 Session 恢复指令

继续执行 BookTrade BT3 V2.0 微服务改造：读取 `AGENTS.md`、`docs/plans/BookTrade_Microservices_Plan_V2/` 主计划与交易契约、`feature-list.json`、`progress.txt` 最近记录及当前 Git 状态。核对实际代码与测试状态，按 `authorized_milestones` 已授权范围与任务依赖顺序恢复未完成任务，一次推进一项：先核对/补充简洁功能设计，再编码实施、运行真实 PG/Redis/MQ 及受影响前后端验证、通过安全检查后原子提交，同步更新 `feature-list.json` 与 `progress.txt`。当前授权里程碑内无可执行就绪任务时立即停止并汇报，未经明确授权不得跨阶段推进或 push。
