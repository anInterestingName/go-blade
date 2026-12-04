# 邮箱验证码重置密码发布与回退

## 发布前检查

- Auth 启用 `EMAIL_LOGIN_ENABLED=true`。通过部署 Secret 注入至少 32 字节的 `EMAIL_HMAC_SECRET`，所有 Auth 副本使用同一密钥。该密钥轮换后旧发码事务失效。
- 根据 SMTP 服务配置 `SMTP_HOST`、`SMTP_PORT`、`SMTP_USERNAME`、`SMTP_PASSWORD` 和 `SMTP_FROM`。465、2465 使用隐式 TLS，其他端口使用 STARTTLS。Auth 需要可验证的证书及可用的发件地址。
- 核对已有 `blade_user`、`blade_tenant`、`blade_auth_email_binding`、`blade_auth_email_code`、`blade_auth_email_flow`、`blade_auth_email_rate` 和 `blade_auth_browser_session`。本次无需执行 DDL。
- 多副本部署使用共享 MySQL 和 Redis，确保图形码、密码错误锁定和审计消费可跨实例工作。Gateway 的 `TrustedProxyCIDRs` 仅登记实际可信代理网段。
- 功能覆盖 Saber 普通登录页 `/login`。状态正常的邮箱账号含管理员可发起重置。严格密码加邮箱模式使用当前有效绑定。

## 发布顺序和检查

1. 发布 Auth 所有副本。核对 `GetEmailLoginConfig` 返回启用状态，并确认 Auth 已注册 `SendPasswordResetCode`、`ConfirmPasswordReset`。
2. 发布 Gateway。使用隔离测试账号检查两个匿名 POST 路由、统一响应和 `Cache-Control: no-store`。确认正文限制 16 KiB，重置审计只保留元数据。
3. 发布 Saber。使用普通登录页走完实际 SMTP 收件、密码重置和重新登录流程。查验同一账号旧浏览器会话无法刷新。
4. 归档目标环境验收证据。覆盖 1440px、1024px、375px 和深浅主题，记录 Console、Network、邮件主题及提醒。不记录验证码、邮箱地址、事务、密码或 Cookie。

成功后原子递增 `security_revision` 并撤销浏览器会话，用户需以新密码重新登录。旧短效访问令牌按自身有效期过期。

## 回退与故障处理

1. 回退 Saber，移除找回密码入口。
2. 回退 Gateway，使两个匿名路由下线，再按需回退 Auth。共享邮箱开关也服务其他邮箱功能，按实际受影响范围决定是否停用。
3. 保留已生效的密码、安全修订与会话撤销状态。未完成的重置凭证到期失效，恢复服务后用户通过发码重新开始。
4. SMTP 错误时核对 Auth 的投递阶段及提供方状态、发件域名和 TLS 配置。响应的 `accepted=true` 只表示请求受理。若需诊断，按 Trace ID、路由、租户和结果码关联审计。

## 隔离集成复验

使用 [测试 Compose](../deploy/docker-compose/testing.yml) 的 MySQL 8.0.43 及 Redis 7 服务，只绑定本机回环。为每次运行使用独立 Compose 项目。设置 `BLADE_TEST_RUN_DIR` 为本仓库 `dist` 的绝对路径，启动 `mysql` 和 `redis` 两个服务时启用 `with-redis` profile。

在容器中运行 [建库脚本](../deploy/sql/01_schema.sql)，将脚本开头的建库名和 `USE` 目标改为 `blade_password_reset_test`。以 Compose 实际映射端口注入 `BLADE_PASSWORD_RESET_MYSQL_DSN` 与 `BLADE_PASSWORD_RESET_REDIS_ADDR`，MySQL DSN 使用隔离库并启用 `parseTime=true`。

```powershell
go test ./services/gateway/test -tags=integration -run '^TestIntegration_PasswordResetMySQLRedis$' -count=1 -v
```

该用例使用隔离收件箱，验证并发单次消费、两类 Cookie 失效、临时锁定解除、跨租户隔离及 Redis Streams 经 System 持久化的审计。每次复验使用新容器和空测试库，结束后关闭本次 Compose 项目。
