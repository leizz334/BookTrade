# BookTrade 前端

Vue 3、TypeScript、Vite、Vue Router、Pinia、Tailwind CSS、PrimeVue 和 Axios。页面使用真实 FastAPI 接口。图书列表与详情供游客浏览，登录后可管理书目、书评、商品、库存和订单。全局标签管理入口仅向管理员显示。

## Windows 本地运行

使用 Node.js 22、npm 和现有 `booktrade` Conda 环境。在仓库根目录确认 PostgreSQL、Redis 已就绪，并使用当前分支的 FastAPI 实例。已有实例的端口可以通过 `/api/v1/openapi.json` 检查。F-01 使用的后端版本为 `f410ae010001`（`alembic current`）。

```powershell
cd frontend
npm ci
npm run dev
```

打开 `http://127.0.0.1:5180`。Vite 将 `/api` 转发到默认后端 `http://127.0.0.1:8013`。开发 API 可在仓库根目录运行 `python -m uvicorn src:app --host 127.0.0.1 --port 8013 --no-proxy-headers`。可在环境中设置 `BACKEND_URL`，或把 `.env.example` 复制为 `.env.local` 后修改。公开书市从实时商品列表读取数据，也可使用卖家分享链接直接查看对应商品。站点使用书名和作者生成封面样式，OpenAPI 未提供封面图片或分类字段。按作者和语言筛选，书名和作者可用于搜索。

```powershell
npm run typecheck
npm run lint
npm test
npm run build
npm run preview
```

构建产物位于 `dist/`，本地预览端口为 `4180`。修改 API 契约时，从运行的 FastAPI 实例下载 `/api/v1/openapi.json` 至 `openapi/booktrade.json`，再执行 `npm run api:generate`。`src/api/schema.d.ts` 由生成器维护。

## 本地邮箱注册

将开发 API 的 `PUBLIC_BASE_URL` 设为浏览器访问的前端地址，例如 `http://127.0.0.1:5180`。FastAPI 和 Celery Worker 必须使用同一个 BookTrade Redis DB 与前缀。使用已有 Gmail 发件账号时，保留本机应用密码并验证 Worker 的 SMTP 路径。本环境实际验收使用 `MAIL_SERVER=smtp.googlemail.com`、`MAIL_PORT=465`、`MAIL_STARTTLS=false` 和 `MAIL_SSL_TLS=true`。修改邮件配置后重启对应的 BookTrade Worker。

注册后使用邮件验证链接激活，然后登录。从邮箱打开的地址应指向运行中的前端入口。邮件排队暂不可用时，可以使用页面的「重发验证」入口。

## 开发库演示数据

在仓库根目录使用 `booktrade` Conda 环境。执行前检查 `alembic current`，仅对开发库 `booktrade` 使用已审核的迁移。测试环境继续使用 `.env.test`，数据播种脚本会拒绝该数据库。

在 Git 忽略的 `.env.demo` 写入一个至少 12 字符的随机 `BOOKTRADE_DEMO_PASSWORD`。此值仅在创建缺失的演示账号时使用。脚本按固定 UUID 插入缺失记录，已存在的库存、价格和密码会保留。

```powershell
python -m dotenv -f .env.demo run --no-override -- python -m scripts.seed_demo --apply
python -m scripts.seed_demo --check
```

买家为 `buyer@demo.booktrade.example.com`，卖家为 `shop1@demo.booktrade.example.com`、`shop2@demo.booktrade.example.com`、`shop3@demo.booktrade.example.com`。这些演示身份使用保留的示例域名，可用于本地登录和交易演示。

## 真实接口 Playwright 冒烟

使用现有 `.env.test`，其数据库须为 `booktrade_test`，Redis 须使用 DB 15。为本次运行生成独立前缀，测试账号、书目、标签、商品和交易只用于本次验证。推荐在仓库根运行自动驱动（先安装 Chromium）：

```powershell
npm.cmd --prefix frontend exec -- playwright install chromium --only-shell
conda run -n booktrade python -m dotenv -f .env.test run -- python -m scripts.run_browser_qa
```

如需逐步检查，可手动打开以下三个 PowerShell 窗口。

**窗口 1**，在仓库根目录设置本次变量，生成固定流程所需的数据并启动 FastAPI。把本次支付测试密钥留在后端及测试窗口中。

```powershell
conda activate booktrade
$env:REDIS_KEY_PREFIX = 'booktrade:test:frontend:' + [guid]::NewGuid().ToString('N').Substring(0, 12) + ':'
$env:SIMULATED_PAYMENT_SECRET = [guid]::NewGuid().ToString('N') + [guid]::NewGuid().ToString('N')
$env:PUBLIC_BASE_URL = 'http://127.0.0.1:5181'
$env:FLASH_SALE_TEST_MODE = 'true'
$env:BOOKTRADE_FIXTURE_PYTHON = (Get-Command python).Source

python -m dotenv -f .env.test run --no-override -- python -m alembic current
python -m dotenv -f .env.test run --no-override -- python -m frontend.e2e.fixtures seed
python -m dotenv -f .env.test run --no-override -- python -m uvicorn src:app --host 127.0.0.1 --port 8014 --no-proxy-headers --no-access-log
```

**窗口 2**，在 `frontend/` 启动 Vite。如果现有开发服务占用端口，可改用其他本地端口，同时更新 `PUBLIC_BASE_URL`、`BACKEND_URL` 和测试的 `BOOKTRADE_E2E_URL`。

```powershell
$env:BACKEND_URL = 'http://127.0.0.1:8014'
npm run dev -- --port 5181
```

**窗口 3**，激活 `booktrade` 并切到 `frontend/`。使用与窗口 1 相同的临时 `SIMULATED_PAYMENT_SECRET`。如需保存截图，设置 `BOOKTRADE_SCREENSHOTS` 为输出目录。

```powershell
$env:BOOKTRADE_FIXTURE_PYTHON = (Get-Command python).Source
$env:BOOKTRADE_E2E_URL = 'http://127.0.0.1:5181'
$env:FLASH_SALE_TEST_MODE = 'true'
npx playwright install chromium --only-shell
npm run test:e2e
```

Playwright 报告位于本地 `playwright-report/`。验证链接由夹具读取隔离测试库中的 Outbox 事件并在本地生成；重置链接仍从隔离 Celery 队列读取。测试期间请勿运行连接该测试库的 Dispatcher 或该前缀的 Worker，不会发送真实邮件。签名回调在 Node 测试进程中生成，实际页面向 FastAPI 查询订单状态。为得到全新的测试账号与商品，重新执行前应先在窗口 1 停止该测试 API，再运行清理命令和播种命令。

```powershell
python -m dotenv -f .env.test run --no-override -- python -m frontend.e2e.fixtures cleanup
python -m dotenv -f .env.test run -- python -m pytest -q
```

清理根据本次 fixture 账号、标签和专用前缀删除本次生成的数据。保留 `.e2e-fixture.json` 直到清理完成，该文件被 Git 忽略。

## 对接范围

- 认证通过现有 JWT API。Token 对应当前标签页，保存在 `sessionStorage`，刷新可恢复，标签页关闭时由浏览器清理。浏览器脚本可访问这份存储，因此应避免第三方脚本和注入内容。应用不通过 `v-html` 渲染用户文本。前端角色信息只用于菜单和按钮展示，FastAPI 负责授权。
- 浏览器导航到邮件中的验证或重置链接时，Vite 开发和预览服务将接收 HTML 的 `GET /api/v1/auth/verify/<token>`、`GET /api/v1/auth/password-reset-confirm/<token>` 跳转到对应 Vue 页面。JSON 请求和 POST 继续转发给 FastAPI。独立静态托管时应在同源网关复用上述规则，并为 Vue 路由提供 SPA 回退。现有 FastAPI 中间件已对验证和重置链接的 Token 脱敏，生产部署时还须核对网关日志。
- 同源代理避免浏览器跨域配置。实际部署应使用 HTTPS，让 JWT 和用于幂等键的 Web Crypto 在安全上下文中工作。
- 支付模拟凭证只配置在服务端和隔离验收进程中。买家页展示支付截止时间和 API 返回的状态。超时取消和返库仍由现有 Celery 任务处理。
- 公开商品 `GET /api/v1/listings/` 支持分页、书目、关键词、库存、价格筛选与排序，返回书目摘要及卖家用户名。原详情默认响应仍可用，`include_context=true` 提供额外信息。下架商品保留在卖家列表中，公开详情返回 404。
- BT2-M5 已验证隔离浏览器抢购、支付、取消、榜单和收藏。生产入口保持关闭；独立前端项目部署仍需环境专属 HTTPS 和运维配置。
