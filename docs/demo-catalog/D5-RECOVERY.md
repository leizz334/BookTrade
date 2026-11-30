# D5 恢复检查点

日期：2026-11-30。固定 Worktree / 分支 `demo/catalog-expansion`；起点 `265b58a`。

## 完成状态

- D1–D4 既有验收不重做、不重采目录、不重置数据。
- F1 `71b209a`：真实商品关联 API、响应式卡片/详情、数据库时间/中文状态。
- F2 `45d0e2d`：独立严格演示门禁、十场真实活动场景、Stream 及切换命令。
- F3 `0d50348`：浏览器/交易/并发验收、截图及 PG/Redis/Stream 对账。
- D5：最终全量 182 passed、前端 38 passed、原有 Playwright 6 passed、真实演示 Chromium 9 检查；任务全部 PASS。最终提交用 `git log -4 --oneline` 查看，不自动 push。

## 最终服务

- `BookTrade-Demo` 持久计划任务 Running；前端/API 同源 `http://127.0.0.1:5181/`，Swagger `/api/v1/docs`。
- 轻量单 API；抢购默认关闭，Stream/Observer/Prometheus/Grafana 停止。
- 独立 `booktrade-demo-regression` PG/Redis 已按指定命令停止，未删卷。
- 300 书/600 商品/50 账号/500 书评/500 收藏及原 300 历史订单保留。真实演示/验收额外订单保留：最终合计 245 已支付、67 已取消、0 待支付；库存 3655 +245 已支付 =3900，差额 0。
- 最新 Stop→Start 前后原种子列指纹、所有订单状态计数、库存和其他项目容器状态/启动时间保持。

## 操作与边界

使用 `docs/operations/demo.md`。需要抢购时 `scripts/demo.ps1 FlashOn`，随后 `FlashCheck`，结束 `FlashOff`。买家 `buyer@demo.booktrade.example.com` 已参加序号 0/1 场；可选序号 2/3，或未参加对应活动的其他演示买家。密码只在 WSL 私有 env 中，文档有本机读取命令。

不要重置已开放活动、延长窗口、换幂等键盲买、恢复取消买家的资格或删除旧账本。活动随着真实时间自然开始/结束。`202` 不等于成功；PG 订单提交后才展示成功。

最终证据：`d5-acceptance.json`、`d5-backend-regression.xml`、`d5-runtime-verification.json`、`d5-sensitive-config-check.json`、`flash-browser-acceptance.json`、`flash-reconciliation.json`、`flash-final-disabled-browser.json` 及 `screenshots/flash-*.jpg`。旧证据保留，不能把旧覆盖率/监控演练当作本次新测试。

原有未跟踪的 AGENTS/CLAUDE、计划素材、面试文档和原始文献文件未纳入本次提交。私有 env、认证令牌、浏览器夹具未入 Git。没有 push、全局清理、数据库 reset 或数据卷删除。阶段已完成，等待下一项明确授权。
