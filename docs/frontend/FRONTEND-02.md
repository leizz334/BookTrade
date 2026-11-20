# FRONTEND-02 验收记录

## T1 邮箱注册

2026-11-20 在 Windows Chromium、Vite、FastAPI 和 WSL Celery 验证。

- 浏览器复现：填写中文用户名（其余字段有效）并点击注册。Network 记录 **0 个注册请求**，Console 未出现 JavaScript 错误。用户名的原生约束 `validity.patternMismatch=true`，提交事件被浏览器截断，页面没有持久的错误信息。
- 修复后同样操作仍发送 0 个请求，页面显示中文提示，焦点与 `aria-invalid` 指向用户名。注册页面拦截重复提交，并反馈本地校验、HTTP 400/422、409、429、503 和连接失败。服务端保留原有认证规则。
- 邮件运行环境的初次注册返回 201，FastAPI 排队成功，但 Celery 在 `smtp.gmail.com` 的 TLS 连接被重置。WSL 使用 `smtp.googlemail.com:465`（隐式 TLS，证书校验开启）通过 SMTP 认证，后续真实任务成功，执行耗时 3.33 秒。
- 第二轮使用唯一 Gmail 测试别名。浏览器 Network 收到 **POST 201**，PostgreSQL `is_verified=false`，验证前登录被拒（403）。通过 IMAP 只读查询确认目标邮件在 Gmail **INBOX**，匹配主题、唯一收件人和实际发件人。浏览器打开邮件里的链接，显示通过，PostgreSQL 变为 **true**，随后登录进入订单页。浏览器 JavaScript 错误为 0。测试账号和独立 Redis 命名空间已清理。
- 开发机的邮件配置切换至已验证的 SMTP 配置，邮件链接指向本地 Vite 入口。原配置的备份保存在用户本地应用数据目录。源码、截图和记录只包含合成地址或脱敏信息。
- 前端 TypeScript、Lint、生产构建通过，Vitest **21 项通过**（其中注册反馈 8 项）。真实 SMTP 严格区分 Celery 入队、执行与 Gmail 收信。

[表单错误截图](frontend-02/01-signup-validation.jpg) · [邮箱验证成功截图](frontend-02/02-email-verified.jpg)


## T2 开发库迁移与演示数据

- 迁移前检查真实连接为 `booktrade`，Alembic 为 `b734db4c1e01`。在用户本地应用数据目录生成 PostgreSQL 自定义格式备份 `BookTrade/backups/booktrade-pre-frontend-02-20261120-095803.dump`（9526 字节），`pg_restore --list` 可读取 `booktrade` 用户和书目表数据条目。
- 升级至 `f410ae010001`。升级前后原用户、书目、书评、标签和关联行数同为 `1 / 0 / 0 / 0 / 0`。保留已有用户与服务数据。
- 两次连续运行 `scripts.seed_demo`。第一次新增 4 账号、24 书目、6 标签、32 标签关系、18 书评、36 商品。第二次所有表新增数均为 **0**，总数一致。36 件商品的状态记录包含 32 条在售和 4 条下架。数据集包含缺货商品、不同价格及多个卖家出售同一书目的场景。
- 播种脚本单测 4 项通过，Vite 代理访问开发库公开书目返回 HTTP 200 和 24 条记录，演示卖家登录及本人 12 条商品查询返回 200。演示口令通过 Git 忽略的 `.env.demo` 提供。


## T3 公开书市与书目联动

- `GET /api/v1/listings/` 返回在售 Listing、独立书目对象和卖家用户名。支持 `page`、`page_size`、`book_uid`、标题与作者关键词 `q`、`in_stock`、`max_price_cents` 和时间或价格排序。使用 PostgreSQL 一次联接查询，分页以唯一 UUID 打破排序并列。卖家邮箱、姓名、已占用库存和凭证均未加入公开响应。
- 原详情响应形状保留。前端请求 `include_context=true` 获取书目与卖家信息。游客可浏览书目和报价，购买需要登录。商品价格与下单权限仍由现有写接口校验。
- 真实 `booktrade_test` 的 Listing 定向 Pytest **10 项通过**，包括接口基线 405、分页、字面搜索、库存、价格、下架不可见和详情兼容。前端 Vitest **21 项通过**，类型、Lint 与构建通过。
- 开发库浏览器验证两页各 12 个不同商品，搜索「植物的日常」得到两位卖家报价，书目与商品双向导航正常，访客购买入口跳转登录，演示买家登录后可见提交订单按钮。


## T4 界面与最终回归

- 首页从开发库分别展示新入书架、不同作者的精选书目和最新公开商品。在 320、390、768、1024 和 1440 像素宽度实测主标题保持两行，页面无横向滚动。书库与书市使用一致的筛选区，分页保留已提交的筛选条件。
- 商品卡片分行展示作者与卖家，区分缺货与可售状态。商品详情展示价格、库存、卖家及下单入口。卖家中心在窄屏使用可操作卡片布局，在宽屏保留表格语义和现有写操作。Vite 生产报告的卖家页路由分包由 84.37 kB 降至 2.69 kB（gzip）。
- 代码审查后继续使用最新书目查询，避免卖家页显示会话中已被改名的旧标题。播种程序拒绝查询参数覆盖数据库地址，新增保护回归用例。第三次播种各表新增仍为 0。
- TypeScript、Lint 和生产构建通过。Vitest **22 项通过**。用真实 `booktrade_test` 和独立 Redis 运行 Playwright **5 项通过，32.4 秒**。覆盖注册、邮箱链接、登录与限流、网络恢复、买家和卖家权限、商品库存、下单取消与已授权模拟支付，以及从书目筛选报价；隔离样本已经清理。后端全量 Pytest **114 项通过**，0 失败，0 跳过，3 条依赖弃用警告（108.26 秒）。

### 最新截图

- [桌面首页](frontend-02/03-home-desktop.jpg) · [移动首页](frontend-02/04-home-mobile.jpg)
- [社区书库](frontend-02/05-catalog.jpg) · [二手书市](frontend-02/06-market.jpg)
- [商品详情](frontend-02/07-listing-detail.jpg) · [书目详情及在售报价](frontend-02/08-book-detail.jpg)
- [卖家工作台](frontend-02/09-seller-desktop.jpg) · [移动卖家中心](frontend-02/10-seller-mobile.jpg)

截图中的书目、书评、标签和商品来自 `booktrade` 的演示数据。启动与重放说明见 [前端 README](../../frontend/README.md)。
