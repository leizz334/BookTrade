# BASE-01 现有业务审计

审计日期为 2026-11-19。业务源码基线为 ENV-01 提交 `7b72b7c`，改造范围以[总计划](BOOKTRADE_MASTER_PLAN.md)为准。

“保留”表示复用现有能力或结构。“修复”表示已有实现与目标或自身契约有明确差异。“补充”指增加现有流程必需的能力、约束或测试。“新增”指当前没有实现入口的功能。源码确认、只读实测及待验证行为在下文分别注明。BASE-01 的验收状态仅适用于审计交付。

## 1. 共用入口、权限与数据层

- `src/__init__.py` 注册 `/api/v1/auth`、`/api/v1/books`、`/api/v1/reviews` 和 `/api/v1/tags`，OpenAPI 与 Swagger 也位于版本前缀下。`src/middleware.py` 管理 Host、CORS 和请求路径日志。路由通过 `get_session` 获得 SQLModel 异步会话，服务显式提交写入。Alembic 读取同一个 `Config.DATABASE_URL`，使用 SQLModel 元数据和独立连接执行迁移。 [路由挂载](../../src/__init__.py#L21-L47) · [中间件](../../src/middleware.py#L12-L37) · [会话](../../src/db/main.py#L8-L23) · [迁移入口](../../migrations/env.py#L10-L30)
- `TokenBearer` 解析 JWT，查 Redis JTI 黑名单，再由 Access/Refresh 子类检查类型。`get_current_user` 按 JWT 邮箱查询用户。`RoleChecker` 再按数据库中的 `is_verified` 和角色判断。后文“已验证 user/admin”包含这条公共依赖链。匿名 Bearer 请求实测 403，失效或已撤销令牌源码映射到 401，未验证账号为 403，角色不符当前为 401。`errors.py` 还注册了书目、用户、标签缺失的 404 和数据库异常的 500。 [认证依赖](../../src/auth/dependencies.py#L25-L88) · [错误映射](../../src/errors.py#L94-L253) · [Redis 黑名单](../../src/db/redis.py#L5-L15)

### PostgreSQL 实体与约束

测试库只读查询确认了 Alembic 版本 `a04d79012711`，以下约束与三份迁移一致。五张表仅有主键索引，外键未声明数据库级 `ON DELETE` 级联规则。

| 表 | 实际结构与关系 | 对后续改造的影响 |
|---|---|---|
| `users` | UUID 主键，邮箱、用户名、姓名、哈希、验证状态为非空，角色默认 `user`。`email` 和 `username` 均无唯一约束或唯一索引。`User` 关联书目和书评。 | U-01 先确定规范化和旧数据冲突处置，再用 PostgreSQL 唯一约束兜底。 [ORM](../../src/db/models.py#L9-L32) · [迁移](../../migrations/versions/11d1f79aef4d_add_users.py#L25-L38) |
| `books` | UUID 主键，标题、作者、出版商、出版日期、页数、语言为非空。`user_uid` 是可空的用户外键。`Book` 关联书评和标签。 | B-01 明确空所有者和相关数据的删除规则，B-02 依据实际查询验证分页与排序。 [ORM](../../src/db/models.py#L60-L82) · [迁移](../../migrations/versions/11d1f79aef4d_add_users.py#L39-L56) |
| `reviews` | UUID 主键，整数评分和正文非空，`user_uid`、`book_uid` 均为可空外键，无评分 CHECK。 | R-01 明确评分范围和必需关联，并验证删除策略下书目与评论的实际持久化结果。 [ORM](../../src/db/models.py#L88-L100) · [迁移](../../migrations/versions/dba4f311e944_add_review_table.py#L25-L43) |
| `tags`、`booktag` | 标签 UUID 主键和非空名称，名称无唯一约束或唯一索引。关联表以两个非空外键组成复合主键。 | T-01 保留关联唯一性，明确标签名称去重规范，并验证重复请求与并发、删除对既有关系的影响。 [ORM](../../src/db/models.py#L38-L54) · [迁移](../../migrations/versions/a04d79012711_add_tags_table.py#L24-L36) |

## 2. 用户与认证

`auth/routes.py` 处理 HTTP、邮件入队和响应。`schemas.py` 定义表单与用户响应。`service.py` 的 `UserService` 按邮箱读取用户、写入 bcrypt 哈希及默认角色，并提交新增或更新。`utils.py` 管理 bcrypt、JWT 和邮件链接签名。`dependencies.py` 负责认证、用户解析和角色检查。`celery_tasks.py` 的 `send_email` 从 Redis 队列消费，用 `mail.py` 构建 HTML 邮件并调用 FastMail。路由返回成功只能表明业务流程执行到入队返回。 [用户服务](../../src/auth/service.py#L10-L47) · [认证工具](../../src/auth/utils.py#L11-L76) · [邮件任务](../../src/celery_tasks.py#L5-L16) · [邮件配置](../../src/mail.py#L8-L32)

以下路径以 `/api/v1/auth` 为前缀。状态来自注册路由与源码。对未执行写入的操作，表中状态描述代码分支。

| 接口 | 请求、响应与调用流程 | 分类与证据 |
|---|---|---|
| `POST /signup` | 公开。`UserCreateModel` 接收姓名、用户名、邮箱和密码。`user_exists` 按原始邮箱查询，已存在返回 403。`create_user` 写入 bcrypt 哈希、默认 `user` 和未验证账号后提交，再签名邮箱、入队验证邮件。201 返回 `message`、`user`，路由未声明专用响应模型。 | **保留**注册、哈希与验证主流程。**修复/补充**输入规则、唯一性、显式安全响应和提交后邮件失败处理。 [路由](../../src/auth/routes.py#L60-L98) · [模型](../../src/auth/schemas.py#L11-L28) · [服务](../../src/auth/service.py#L20-L37) |
| `GET /verify/{token}` | 公开签名链接。解码后按邮箱查询，将 `is_verified` 设为 true 并提交，200 返回消息，未找到用户返回 404。无邮箱分支显式返回 500，解码失败时返回值为空，随后访问 `.get()` 也进入 500。 | **保留**验证状态流转。**修复**无效链接错误和用途、有效期判定，**补充**重复访问约定与测试。 [路由](../../src/auth/routes.py#L101-L124) · [解码](../../src/auth/utils.py#L59-L76) |
| `POST /login` | 公开。`UserLoginModel` 接收邮箱和密码。查询用户并校验 bcrypt。200 返回消息、access/refresh、用户邮箱与 UID，错误凭据为 400。预设 access 有效期 3600 秒、refresh 2 天。无数据库写入。 | **保留**凭据验证和双令牌。**补充**未验证账号的令牌签发策略、TTL 测试和响应约定。 [路由](../../src/auth/routes.py#L127-L163) · [签发](../../src/auth/utils.py#L14-L44) · [请求模型](../../src/auth/schemas.py#L48-L50) · [错误](../../src/errors.py#L126-L135) |
| `GET /refresh_token` | 需 Refresh Bearer，经 JWT、Redis 和类型检查。再次比较过期时间，用旧用户载荷签发 access，200 返回 `access_token`，不查询 PostgreSQL。过期或撤销返回 401，有效但类型为 access 时返回 403。 | **保留**分离 Refresh/Access。**修复**过期时间和重新签发的载荷一致性，**补充**账号状态、撤销和错误契约验证。 [路由](../../src/auth/routes.py#L166-L175) · [依赖](../../src/auth/dependencies.py#L25-L64) |
| `GET /me` | 已验证 user/admin。按邮箱读取当前用户，200 `UserBooksModel` 含用户资料及书目、书评，响应字段排除哈希。 | **保留**当前用户与关系读取。**修复**数据库用户缺失时的空值处理，**补充**角色、验证状态、响应字段测试。 [路由](../../src/auth/routes.py#L178-L182) · [模型](../../src/auth/schemas.py#L31-L45) · [依赖](../../src/auth/dependencies.py#L67-L88) |
| `GET /logout` | 需 Access Bearer。将当前 access JTI 写入 Redis，固定 TTL 3600 秒，200 返回消息，无 PostgreSQL 写入。 | **保留**Redis 黑名单。**补充**明确是仅撤销 access 还是整会话退出，按契约验证 refresh、重复退出与 TTL。 [路由](../../src/auth/routes.py#L185-L193) · [黑名单](../../src/db/redis.py#L5-L15) |
| `POST /send_mail` | 公开。`EmailModel` 接收 `addresses: list[str]`，直接入队欢迎邮件，无数据库操作，200 消息声称已发送。 | **修复**明确是否保留公开入口，修正入队与送达语义。权限与外部邮件路径列为待单独确认的认证范围。 [路由](../../src/auth/routes.py#L48-L57) · [模型](../../src/auth/schemas.py#L53-L54) |
| `POST /password-reset-request` | 公开。`PasswordResetRequestModel` 接收邮箱。签名邮箱，入队重置邮件，200 返回通用消息。无数据库读取或写入，邮件链接指向下行 POST 路由。 | **保留**异步邮件流程与通用响应形状。**修复**验证/重置签名用途隔离，**补充**实际链接落点与输入策略。 [路由](../../src/auth/routes.py#L197-L217) · [模型](../../src/auth/schemas.py#L57-L58) |
| `POST /password-reset-confirm/{token}` | 公开签名链接配 `PasswordResetConfirmModel`（两次新密码）。不一致返回 400，解码后按邮箱查询，未找到返回 404。重新 bcrypt 并提交，200 返回消息。无邮箱或解码失败进入 500。 | **修复**令牌用途和错误路径。**补充**与注册一致的密码规则及实际重置回归，重置功能其余变更需单独确定边界。 [路由](../../src/auth/routes.py#L220-L255) · [模型](../../src/auth/schemas.py#L61-L63) |

### 已确认问题与未覆盖范围

- **U-01 注册校验与竞争。** `UserCreateModel` 对姓名、用户名、邮箱只有最大长度，对密码只有最小长度。离线诊断确认空姓名、空用户名和非邮箱格式可通过该模型。服务只查邮箱，`users` 实际仅有 UID 主键。单次查重后提交缺少数据库唯一性保护，用户名也无查重。没有执行并发注册。 [请求模型](../../src/auth/schemas.py#L11-L16) · [写入顺序](../../src/auth/routes.py#L71-L98) · [用户约束](../../migrations/versions/11d1f79aef4d_add_users.py#L25-L38)
- **U-01 验证边界。** 验证和重置都用同一签名器、相同邮箱载荷，`loads()` 未限制最大年龄。两处解码后访问空值，验证链接构造硬编码 HTTP。请求日志记录整个路径，链接令牌位于路径中。根据源码确定这些缺口，本次没有访问验证链接或触发写入。 [签名器](../../src/auth/utils.py#L59-L76) · [验证](../../src/auth/routes.py#L78-L124) · [重置](../../src/auth/routes.py#L197-L245) · [日志](../../src/middleware.py#L14-L24)
- **U-01 邮件边界。** 用户提交在邮件入队之前，路由没有针对入队失败的恢复逻辑。实际 SMTP 仍未验证，邮件连接代码硬编码端口和 TLS 等已有配置字段。未来应在约定可控的设施中验证邮件，避免将任务提交等同于送达。 [提交](../../src/auth/service.py#L25-L37) · [入队](../../src/auth/routes.py#L78-L98) · [设置](../../src/config.py#L11-L21) · [邮件配置](../../src/mail.py#L8-L19)
- **U-02/U-03 认证契约。** 同一令牌在 `TokenBearer` 内解码两次。签发使用本地无时区的 `datetime.now()`，需验证非 UTC 环境的 TTL。刷新载荷沿用无 `role` 的 refresh payload，授权本身仍查询数据库角色。退出只记录当前 access JTI。数据库查不到用户时会把 `None` 交给 `RoleChecker`，随后访问 `is_verified`。认证与授权的 401/403 需按不同情形收敛。 [令牌](../../src/auth/utils.py#L14-L56) · [登录及刷新](../../src/auth/routes.py#L134-L193) · [依赖](../../src/auth/dependencies.py#L29-L88) · [错误](../../src/errors.py#L136-L189)
- **实测边界。** `/me` 和 `/refresh_token` 匿名 403 已观察。`test_auth.py` 为空。注册、邮箱验证、正常登录/刷新、退出后的撤销行为、角色与所有者、邮件和密码重置没有端到端覆盖。 [认证测试文件](../../src/tests/test_auth.py)

## 3. 书目

`books/routes.py` 注册书目 API，`schemas.py` 定义创建、修改、基本及详情响应，`BookService` 执行查询和提交。`Book` 响应含 UID、标题、作者、出版商、出版日、页数、语言和时间字段。`BookDetailModel` 另含 `reviews[]`、`tags[]`。列表响应为基本模型，ORM 的两条关系配置为 `selectin`。现有路由都要求已验证 user/admin，另有独立的 Access Bearer 实例。 [路由](../../src/books/routes.py#L13-L100) · [契约](../../src/books/schemas.py#L11-L42) · [ORM](../../src/db/models.py#L60-L82)

| 接口（`/api/v1/books`） | 请求、响应与数据库操作 | 分类与证据 |
|---|---|---|
| `GET /` | 无分页或筛选参数。200 `list[Book]`，`get_all_books` 查全部，按 `created_at DESC`。 | **保留**基本列表能力。**补充**有界分页、稳定排序和筛选。 [路由](../../src/books/routes.py#L19-L25) · [查询](../../src/books/service.py#L12-L17) |
| `GET /user/{user_uid}` | 路径是字符串。200 `list[Book]`，按目标用户 FK 查询、创建时间倒序，无匹配行返回空列表。 | **保留**按用户查询。**补充**UUID、分页和公开资料范围。 [路由](../../src/books/routes.py#L28-L37) · [查询](../../src/books/service.py#L19-L28) |
| `POST /` | `BookCreateModel` 接收标题、作者、出版商、出版日期字符串、页数和语言。`create_book` 解析日期、从令牌记录用户 UID、插入并提交。201 `Book`。 | **保留**创建及归属。**修复**日期和数值校验，使用已解析的当前用户。 [路由](../../src/books/routes.py#L40-L53) · [写入](../../src/books/service.py#L39-L56) |
| `GET /{book_uid}` | 路径是字符串。`get_book` 按 UID 查询首行，存在返回 200 `BookDetailModel`，缺失返回 404 `book_not_found`。 | **保留**详情和缺失分支。**补充**UUID 验证、详情读权限和关系数据测试。 [路由](../../src/books/routes.py#L56-L69) · [查询](../../src/books/service.py#L30-L37) |
| `PATCH /{book_uid}` | `BookUpdateModel` 五个字段均必填且无出版日。按 UID 查询后逐字段赋值并提交，200 `Book` 或 404。 | **修复**所有者校验及 PATCH 语义，**补充**更新时间、非法字段与不修改数据的回归。 [路由](../../src/books/routes.py#L72-L84) · [模型](../../src/books/schemas.py#L37-L42) · [更新](../../src/books/service.py#L58-L73) |
| `DELETE /{book_uid}` | 按 UID 查询，等待 `session.delete` 后提交，路由声明 204，缺失 404。 | **修复**所有者校验。**补充**有书评或标签的删除验证，按真实数据状态确认关联保留或清理规则。 [路由](../../src/books/routes.py#L87-L100) · [删除](../../src/books/service.py#L75-L86) |

- **B-01/U-03。** 修改、删除服务只按书目 UID 查询，路由没有传入所有者或验证目标归属。全体已验证 user/admin 共用同一角色依赖。路径字符串未在 HTTP 层作 UUID 校验。离线诊断确认非法日期字符串、空文本和零页数可通过输入模型，日期格式错误在服务的 `strptime()` 抛异常。PATCH 要求全字段，代码也未更新 `update_at`。 [路由](../../src/books/routes.py#L72-L100) · [入参](../../src/books/schemas.py#L28-L42) · [写入](../../src/books/service.py#L39-L86) · [时间字段](../../src/db/models.py#L71-L73)
- **B-02。** 两个列表把全部匹配行读入内存，只以创建时间排序。**补充**分页、相同时间下的稳定次序和筛选，**新增**总计划要求的公开信息浏览。当前公开访问不存在，匿名列表实测 403。当前 `Book` 响应未包含 `user_uid`，公开契约需明确哪些书目关系字段应暴露。 [列表路由](../../src/books/routes.py#L19-L37) · [查询](../../src/books/service.py#L12-L28) · [响应](../../src/books/schemas.py#L11-L25)
- **测试现状。** 4 个旧用例名义上涉及全量查询、创建、详情、更新。其断言和依赖问题见第 6 节。没有可信证据确认已认证 CRUD、404、关联删除、对象授权、并发或分页行为通过。 [旧用例](../../src/tests/test_book.py#L6-L45)

## 4. 书评

`reviews/routes.py` 注册四个端点，`ReviewService` 复用书目和用户服务解析关联，`schemas.py` 定义评分、正文和嵌套响应。列表限已验证 admin，其余支持已验证 user/admin。现有书评路由未声明 `ReviewModel` 响应模型，该模型当前用于书目详情及用户资料嵌套。 [路由](../../src/reviews/routes.py#L8-L63) · [服务](../../src/reviews/service.py#L14-L86) · [契约](../../src/reviews/schemas.py#L8-L20) · [书目详情](../../src/books/schemas.py#L23-L25)

| 接口（`/api/v1/reviews`） | 请求、响应与数据库操作 | 分类与证据 |
|---|---|---|
| `GET /` | admin。查全部 `Review`，按创建时间倒序，200 ORM 序列化数组。 | **保留**列表查询。**补充**稳定且有界的列表契约及权限检查。 [路由](../../src/reviews/routes.py#L13-L21) · [查询](../../src/reviews/service.py#L64-L69) |
| `GET /{review_uid}` | 路径字符串，按 UID 查询首行。找到时处理函数没有返回值，落到 200 `null`。未找到执行裸 `raise`，进入通用 500。 | **修复**成功返回书评和缺失返回 404。裸 `raise` 处没有正在处理的异常。 [路由](../../src/reviews/routes.py#L24-L29) · [查询](../../src/reviews/service.py#L57-L62) · [错误](../../src/errors.py#L232-L241) |
| `POST /book/{book_uid}` | 路径字符串及 `ReviewCreateModel`（整数评分、正文）。按 UID 查书目，按当前用户邮箱查用户，建立 ORM 关系、插入并提交。正常返回 200 和书评。 | **保留**用户/书目关联及创建。**修复**宽泛捕获将明确的缺书/缺人 404 转成 500。**补充**评分、正文和响应校验。 [路由](../../src/reviews/routes.py#L32-L46) · [服务](../../src/reviews/service.py#L19-L55) |
| `DELETE /{review_uid}` | 按邮箱查用户，按 UID 查书评。缺失与所有者不符共用 403。比较 `review.user` 后调用删除并提交，路由声明 204。 | **保留**所有者校验意图。**修复**异步删除缺少 `await`、缺失分支、对关系对象的比较，按用户 UID 授权并用查询验证持久化。 [路由](../../src/reviews/routes.py#L49-L63) · [删除](../../src/reviews/service.py#L71-L86) |

- **R-01。** `AsyncSession.delete` 在现有环境中实测为协程函数，书评服务丢弃协程，SQL 删除未被调用。评分模型只有 `lt=5`，允许零和负值、拒绝 5，正文允许空串，数据库没有评分 CHECK。评分有效范围需在实现时明确。**新增**评论编辑端点，注册路由只提供列表、详情、创建、删除。 [删除实现](../../src/reviews/service.py#L71-L86) · [入参](../../src/reviews/schemas.py#L8-L20) · [迁移](../../migrations/versions/dba4f311e944_add_review_table.py#L25-L43)
- **测试现状。** 只读探测确认匿名列表 403。已认证读取、提交、编辑、删除落库、关联、越权、非法输入及 404 无现有 Pytest 覆盖。异步关系加载和删除后关联行为留给真实 PostgreSQL 验证。

## 5. 标签

`tags/routes.py` 五个端点共用已验证 user/admin 权限，`TagService` 管理名称、标签 UID 及书目关联。`TagModel` 含 UID、名称和创建时间。`TagCreateModel` 是裸名称字符串，`TagAddModel` 包含该模型的列表。所有标签写入均在 Service 内提交。 [路由](../../src/tags/routes.py#L11-L78) · [契约](../../src/tags/schemas.py#L8-L19) · [服务](../../src/tags/service.py#L20-L113)

| 接口（`/api/v1/tags`） | 请求、响应与数据库操作 | 分类与证据 |
|---|---|---|
| `GET /` | 全表按创建时间倒序，200 `list[TagModel]`。 | **保留**标签查询与响应。**补充**角色和实际列表结果测试。 [路由](../../src/tags/routes.py#L19-L23) · [查询](../../src/tags/service.py#L22-L29) |
| `POST /` | `TagCreateModel`。先按原始名称查首行，已存在返回 403 `tag_exists`。否则插入并提交，201 `TagModel`。 | **保留**创建能力。**修复**名称校验、并发去重和冲突约定。 [路由](../../src/tags/routes.py#L26-L38) · [服务](../../src/tags/service.py#L63-L80) |
| `POST /book/{book_uid}/tags` | 路径字符串，接 `TagAddModel`。查书目，缺失 404。按每个名称查 `one_or_none()`，必要时构造标签，追加到关系，提交并刷新。200 `Book` 基本响应不含标签。 | **保留**按名称复用及关联。**修复**书目归属、请求去重和冲突处理，**补充**可验证的关联结果。 [路由](../../src/tags/routes.py#L41-L52) · [关联](../../src/tags/service.py#L31-L52) · [响应](../../src/books/schemas.py#L11-L25) |
| `PUT /{tag_uid}` | 路径字符串及 `TagCreateModel`。查标签，缺失用通用 404，写入名称并在赋值循环中提交、刷新，200 `TagModel`。 | **保留**改名能力。**修复**改名重名、管理权限和错误码一致性。 [路由](../../src/tags/routes.py#L55-L65) · [更新](../../src/tags/service.py#L82-L101) |
| `DELETE /{tag_uid}` | 字符串 UID，声明 204。异步 UID 查询未等待，缺失分支收到的是协程。协程随后被传给 `session.delete`，按源码进入数据库异常 500。 | **修复**等待查询、缺失 404、删除管理权限及关系清理。 [路由](../../src/tags/routes.py#L68-L78) · [删除](../../src/tags/service.py#L103-L113) · [错误](../../src/errors.py#L244-L253) |

- **T-01/U-03。** 普通已验证用户也能改名、删除全局标签和修改任意书目的标签关系，关联服务没有调用者参数。按名称查重无唯一约束兜底，改名也未查重。若已有同名多行，关联的 `one_or_none()` 无法解析唯一标签。关系复合主键已保护同一对 FK，服务仍缺少显式重复和并发处理。重复追加在同一次请求、重试及并发下的具体表现未实测。现有路由没有单标签详情或解绑，T-01 当前验收未要求新增这些端点。 [角色及路由](../../src/tags/routes.py#L14-L78) · [写入](../../src/tags/service.py#L31-L113) · [约束](../../migrations/versions/a04d79012711_add_tags_table.py#L24-L36)
- **测试现状。** 只读探测确认匿名列表 403。创建、关联、改名、删除、404、权限、重复和并发行为无现有 Pytest 覆盖。

## 6. 验证记录

执行命令如下。预检将数据库和角色均核对为 `booktrade_test`，Redis 为 DB 15 与 `booktrade:test:`。数据或约束查询均在显式只读事务内执行。现场 API 检查仅调用 OpenAPI、文档及无 Bearer 的 GET 路径。

~~~powershell
conda run -n booktrade python -m dotenv -f .env.test run -- python -m pytest -q
~~~

| 检查 | 结果 | 覆盖边界 |
|---|---|---|
| 现有 Pytest | **4 passed，0 failed，3 warnings**，退出码 0。警告来自 Starlette 表单解析、fastapi-mail 的 Pydantic 校验器、Starlette TestClient 的 AnyIO 别名。 | `test_book.py` 的四个用例通过。`test_auth.py` 为空。 |
| 已运行的 HTTP API | `GET /api/v1/docs` 和 `GET /api/v1/openapi.json` 均 200。OpenAPI 有 **18 个路径、24 个操作**，auth 9、books 6、reviews 4、tags 5。`GET /auth/me`、`GET /auth/refresh_token`、`GET /books/`、`GET /reviews/`、`GET /tags/` 在版本前缀下匿名均 403，响应 `detail: Not authenticated`。 | 验证路由及匿名入口。已认证的业务成功、权限矩阵和写入副作用未执行。 |
| PostgreSQL、Redis | `booktrade_test` 连接角色为同名角色，只读事务为 `on`，迁移 `a04d79012711`。读取 `pg_constraint` 和 `pg_indexes` 确认第 1 节的约束及索引。测试 Redis DB 15 返回 PONG。 | 仅数据层连通与元数据，现有 Pytest 的会话使用 Mock。 |
| 源码辅助诊断 | 使用已安装的 SQLModel 确认 `AsyncSession.delete` 为协程函数。直接构造输入模型确认本报告记录的注册、书目和书评校验缺口。 | 无 HTTP 写入、无邮件入队、无业务数据变更。 |

旧测试没有断言 HTTP 状态或响应体，也没有将 `fake_book_service` 注入实际路由。断言调用的是 Mock 自动创建的 `get_all_books_called_once()` 等属性，与 Mock 自带的 `assert_called_once_with` 调用检查不同。更新测试用 `PUT`，而路由注册的是 `PATCH`。`conftest.py` 对角色和刷新依赖使用临时新建实例作为 override key，与路由使用的对象不同。四项通过只代表旧用例按其当前断言通过。 [测试](../../src/tests/test_book.py#L6-L45) · [夹具](../../src/tests/conftest.py#L11-L44) · [PATCH 路由](../../src/books/routes.py#L72-L84)

## 7. 改造顺序和 U-01 待办

先完成 `U-01 → U-02 → U-03 → B-01`。注册验证建立账号状态和稳定身份，令牌与角色/对象授权在书目和交易写入之前收敛。明确书目归属和关系删除策略后，按依赖推进 `B-02`、`R-01`、`T-01`，以及 `L-01 → L-02`。商品及库存、订单及交易、缓存及性能和交付保持总计划中的依赖。源码、数据库模型、迁移和路由中未找到 Listing、库存、交易订单或对应任务。`L-01/L-02、O-01～O-05、C-01、P-01/P-02、D-01、F-01` 维持未实施，详见[功能总表](BOOKTRADE_MASTER_PLAN.md#2-功能改造清单)。

### U-01 用户注册与邮箱验证

1. **输入和响应**。在 `src/auth/schemas.py` 明确姓名、用户名、邮箱和密码规则，包括空白、邮箱格式、规范化及 bcrypt 可用长度。注册返回显式响应模型，仅暴露约定用户字段。保留 `/signup`、bcrypt、默认 `user`、未验证状态。
2. **唯一性和失败回滚**。在 `src/auth/service.py` 和 `src/db/models.py` 统一规范化与查重语义。先读取旧数据检查冲突，再编写增量迁移约束邮箱和用户名。不自动删除或合并旧账号。使用数据库唯一约束覆盖竞争，提交失败时回滚并返回稳定的重复响应。
3. **验证链接和状态**。在 `src/auth/utils.py`、`routes.py`、`src/errors.py` 将验证与重置用途区分，验证令牌有效期和载荷，定义重复点击及已过期/无效/用户缺失处理。使用配置的公共 URL 构造链接。避免在 `src/middleware.py` 的日志输出链接凭据，核查 SQL 日志对密码哈希的处理。
4. **通知边界**。明确提交成功、入队失败后的业务响应及可恢复路径。用受控 Celery/邮件替身校验收件地址、链接和入队次数。有测试邮件设施时再验证实际投递。保留密码重置调用边界所需的兼容，重置本身的其余改动单独确认。
5. **授权后实施测试**。校验合法注册持久化、输入错误及安全响应、邮箱和用户名的顺序与并发冲突、失败回滚和入队契约。对有效、无效、过期、用途不符和重复访问的验证链接检查状态码，并从独立 PostgreSQL 会话核对 `is_verified` 和失败时状态不变。真实 SMTP 的结论取决于测试设施。

BASE-01 停在审计与规划。U-01 作为下一项待授权功能。
