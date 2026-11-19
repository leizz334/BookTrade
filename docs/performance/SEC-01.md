# SEC-01 认证与邮件限流

| 接口 | 默认 IP 上限 | 默认账号上限 | 窗口 |
|---|---:|---:|---:|
| `POST /auth/login` | 30 | 8 | 60 秒 |
| `POST /auth/resend-verification` | 20 | 3 | 300 秒 |
| `POST /auth/password-reset-request` | 20 | 3 | 300 秒 |
| `POST /auth/signup` | 20 | 3 | 300 秒 |
| `POST /auth/send_mail` | 20 | 10 | 300 秒 |

表中路径均位于 `/api/v1`。前四个接口使用规范化邮箱，管理员邮件接口使用发起账号 UID。标识在写入 Redis 前以 HMAC-SHA256 散列，在日志中不输出标识。Lua 以单次操作检查两个固定窗口。任一限额用尽时返回 429 和按秒向上取整的 `Retry-After`，未超过的一侧不会被这次拒绝消耗。窗口切换时允许新窗口的流量。Redis 不可用或操作超时返回 503，现有 JWT 撤销检查保持原有的拒绝语义。

各规则由 `.env.example` 中的 `AUTH_*_RATE_LIMIT` JSON 对象配置。IP 以 ASGI 连接对端为准，IPv4 映射的 IPv6 地址归到同一 IPv4 桶。项目的 Uvicorn 启动命令禁用代理头。在可信反向代理部署下，可在代理覆盖外部转发头、禁止直连并明确配置可信代理后启用 ASGI 代理解析。

定向测试 32 项通过。覆盖跨 IP 同账号、单 IP 多账号、伪造转发头、正确密码在限额耗尽后仍被拒绝、12 并发争用 3 个配额、TTL 到期、独立重发与重置配额、Redis 故障拒绝与恢复，以及认证和注册回归。
