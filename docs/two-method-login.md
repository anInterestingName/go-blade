# 两种登录方式：邮箱阶段部署与验收

> 2026-11-17 后续优化：[REQ-2026-023](registration-experience.md) 替代本文“失败清空密码”和“新注册账号再补绑”规则。失败重试与修正账号保留密码，新注册在注册流程内验证邮箱并返回登录；历史未绑定用户仍可补绑，既有会话期限不变。新一轮验收状态见后续需求。

更新：2026-11-16。正式需求：[Saber REQ-2026-021](../../Saber/doc/requirements/REQ-2026-021-two-method-login.md)。本轮推进邮箱 01—04（执行记录留存于本地归档目录）；05 的短信服务商与覆盖地区仍待用户确定，06—09 保留依赖。2465 隐式 TLS 直连诊断邮件已由用户确认收件，首次绑定页面和 Hydra 验收仍待执行。

## 配置与启用

先使用现有迁移入口执行 `000015_password_email_auth.up.sql`；该迁移依赖此前的邮箱绑定表与 `blade_user.email_revision`。保留历史迁移校验和，不使用改表恢复旧凭据。发布 API、Auth、Gateway 和 Saber 对应版本。

| 配置 | 值及要求 |
| --- | --- |
| `EMAIL_LOGIN_ENABLED` | `true`，邮件功能开关 |
| `SMTP_HOST` / `SMTP_USERNAME` | `smtp.resend.com` / `resend` |
| `SMTP_PORT` | 默认 `587`；`465`、`2465` 使用隐式 TLS，其他端口使用 STARTTLS，均校验证书 |
| `SMTP_PASSWORD` | 服务端 Secret 注入 Resend API key |
| `SMTP_FROM` | 已验证域名下的裸邮箱地址，具体值由用户补充 |
| `EMAIL_HMAC_SECRET` | 独立随机至少 32 字节，跨副本一致，存在未完成事务时保持稳定 |
| `AUTH_PASSWORD_EMAIL_REQUIRED` | 默认 `false`；准备完成后受控设置 `true`，所有 Auth 副本一致 |
| `GATEWAY_TRUSTED_PROXY_CIDRS` | 沿用可信代理配置，未配置时仅信任连接对端 IP |

Resend 官方说明支持 `smtp.resend.com`、用户名 `resend`、API key 密码，`25`、`587`、`2587` 使用 STARTTLS，`465`、`2465` 使用隐式 TLS。发送前需要已验证域名。[SMTP 配置](https://resend.com/docs/send-with-smtp)、[域名验证](https://resend.com/docs/dashboard/domains/introduction)。这两项资料于 2026-11-16 查证。

SMTP 连接建立最多等待 5 秒，每次网络读写最多等待 30 秒，单次投递（含 TLS、认证和正文受理）总计最多 60 秒；调用方更短的上下文期限与服务停机取消仍然生效。`邮件DATA提交超时` 表示尚未取得允许发送正文的响应；其后的验证码记录删除是失败清理。2026-11-16 Windows 本机分阶段探测显示，2465 隐式 TLS 握手约 10.96 秒，到 DATA 就绪约 13.70 秒，超过原连接总期限 10 秒及队列期限 12 秒；探测未提交邮件正文。修改代码后须重新启动 Auth，Nacos 配置更新不能替换运行中的二进制。

示例环境变量见 [resend.env.example](../deploy/docker-compose/resend.env.example)。使用 Compose 服务编排时额外合并 [resend.override.yml](../deploy/docker-compose/resend.override.yml)，并通过服务端私有 `--env-file` 注入；仅指定 `--env-file` 不会自动把变量传入容器。私有环境文件不得放入版本控制。

`GET /blade-auth/email/config` 返回 `enabled` 和 `passwordEmailRequired`。`enabled` 只有数据库、摘要密钥和发送器具备配置条件时为真；此检查不联网，不证明外部服务健康或邮件可达。严格策略为真且配置不可用时，登录失败，不回退到旧认证方式。前端始终读取服务端策略；严格策略不受旧 `VITE_EMAIL_LOGIN_ENABLED` 可选入口开关遮蔽。

## 登录和绑定

- 联合登录：`email/code/send` 提交 `account`、`password`、图形验证码；`account` 可为账号或有效登录邮箱。返回随机 `transaction`，再通过 `oauth/token` 或 `email/code/verify` 提交当前密码、`emailCode` 和事务。邮件发送至服务端确定的已验证邮箱。
- 首次使用登录入口且密码核验成功时，可绑定用户收到 `nextAction=enroll`，页面转入首次绑定并保留账号和租户。此响应省略邮件事务，页面提示填写系统账号、当前密码和目标邮箱。完成绑定后返回联合登录。
- 首次绑定：登录页“首次绑定或恢复登录邮箱”，输入账号、当前密码、目标邮箱和图形验证码；通过 `email/enrollment/send|verify` 完成验证。成功只建立绑定，随后重新走联合登录。新注册账号返回 `ENROLL_EMAIL`，页面引导同一受限流程。
- 改绑：个人信息“登录邮箱”输入目标邮箱、当前密码和图形验证码；第一阶段验证码发至原登录邮箱。确认后返回新的事务，目标邮箱收到第二阶段验证码，验证后才替换绑定。两个阶段提交时均重新验证当前密码与会话。
- 解绑：严格策略下拒绝解绑最后登录凭据。历史失效绑定不会自动变成首次绑定资格，须经恢复授权。

严格策略的发送端点先验证当前凭据；账号不存在、密码错误、账号锁定或不可用统一返回40005及“账号或密码错误，请重新输入”，不返回占位事务、不启动邮件冷却。正确密码但需恢复的历史身份返回管理员恢复指引。`accepted` 仅表示真实发信请求受理或有效原事务可继续，不代表邮件最终投递成功。验证码 6 位、有效期 5 分钟，正确密码不能代替验证码；错误上限为 5 次，重发替换同用途同挑战旧事务。事务存储摘要并关联用户、租户、用途、绑定修订、密码哈希摘要和挑战；验证码、密码和浏览器事务凭证不以明文落库。图形验证码、IP 20/小时、租户 500/小时、实际收件邮箱 1/分钟使用共享状态；请求尝试保护与发信窗口独立，账号与邮箱别名不能绕过同一收件邮箱限频。

投递复用既有有界队列与优雅排空。失败或队列满删除对应事务，旧失败回调不能删除重发后的事务；日志不含密码、验证码或地址。队列为进程内队列，进程崩溃后用户可能需要等待限频窗口重发。

首次绑定成功时，在同一数据库事务内结束该绑定码占用的收件邮箱发送窗口。用户可以立即获取新的登录码，发出登录码后重新进入一分钟发送窗口。IP 与租户继续累计请求次数，较新的发送窗口保留原到期时间。

## 凭据恢复

先线下核验本人身份、确认当前租户与用户，建立可追溯工单。工单号只允许 6—80 位字母、数字、点、下划线、斜线或连字符，不录入证件、密码或 Token。

已登录的本租户管理员在“用户管理”选择一名普通用户，点击“恢复登录邮箱”，输入核验工单号与管理员当前密码。Gateway 校验 `user:reset`，Auth 另行通过 System 实时核验管理员角色与状态，拒绝自恢复及管理员目标。恢复原子递增用户修订、删除原绑定及未完成验证码/事务，保存不可变恢复审计，并开放 15 分钟重新绑定窗口。用户仍须提供自己的当前密码、图形验证码及目标邮箱验证码；恢复不直接签发业务 Token。窗口到期或完成一次新绑定后授权自动失效。

管理员失去凭据时，由持有服务端数据库运维权限的部署负责人完成人工核验，在 Auth 模块目录执行：

```powershell
go run ./cmd/email-recovery -f etc/auth.yaml -tenant <核验后的租户> -user <核验后的用户ID> -reference <核验工单号>
```

该命令只连接配置中的数据库，不启动 HTTP 服务，生成相同的十五分钟授权；审计 `actor_id=0` 标识线下运维来源。请用有最小权限的服务端配置注入数据库凭据。若用户同时遗失密码，先执行现有经授权密码重置，再授予恢复窗口；不会在恢复接口返回新密码。这里提供操作流程，未对任何真实账号执行恢复。

## 切换前核对

部署负责人可在目标数据库执行下列只读查询，`:tenant_id` 由数据库客户端绑定实际租户值。输出不含邮箱内容，角色 ID 应与当前角色记录核对，优先处理管理员。

```sql
SELECT u.id, u.account, u.role_id, u.status,
 CASE WHEN b.user_id IS NOT NULL AND b.profile_revision=u.email_revision THEN 'verified'
      WHEN b.user_id IS NULL AND u.email_revision=0 THEN 'enrollment_required'
      ELSE 'recovery_required' END AS email_state
FROM blade_user u
LEFT JOIN blade_auth_email_binding b ON b.tenant_id=u.tenant_id AND b.user_id=u.id
WHERE u.tenant_id=:tenant_id AND u.is_deleted=0;
```

先完成迁移、邮件配置、管理员与目标用户补绑，再统一启用严格策略。不要混用策略不同的 Auth 副本。正式切换前按 [测试文档](../../Saber/doc/test/TEST-REQ-2026-021-two-method-login.md) 登记目标环境、测试账号、真实收件人与执行人。

OIDC 发送时携带 `loginChallenge`，事务只可通过对应 `oauth/login` 完成同一挑战，不能用于本地 Token 接口或另一挑战。Auth 在发送和完成时查询 Hydra 挑战；严格策略下不自动接受历史 skip/remember 会话，新的交互必须重新联合认证。已有 Access/Refresh Token 沿用现有刷新与吊销机制，尚未执行全局强制下线；最终会话切换策略由 09 验收前确定。

## 故障处理与数据保留

SMTP、TLS、频控或数据库故障优先恢复原配置并重发。保持严格策略可防止外部投递故障导致单因素降级。确需回退业务策略时，由部署负责人评估后显式变更所有副本配置；保留绑定修订、恢复审计和迁移历史，清理未完成事务，不回写历史绑定。

SMTP 日志记录连接、认证、收件人、正文提交等失败阶段与 SMTP 状态码，省略提供方原始响应中的地址和凭据。正文结束后提供方返回 `250` 才确认投递受理，随后 QUIT 断连仍保留已受理邮件对应的验证码。收件状态需结合提供方投递记录和收件箱确认。

过期事务按 `expires_at` 拒绝使用。`blade_auth_email_flow` 的过期行已通过 `auth` 服务独立 River Schema（`river_auth`）内置默认开启的分布式小批量定时清理任务（`auth_email_flow_cleanup`，配置项 `Auth.EmailFlowCleanup`，默认每 1 小时按 `500 × 20` 批清理超出 1 小时安全宽限期的过期记录）自动物理清理，**严禁触碰**不可变恢复审计表 `blade_auth_email_recovery`。恢复审计独立保留，保留周期由目标环境负责人确定，恢复窗口到期不等同删除审计。

工程检查通过不代表真实 Resend 收件、真实 Hydra 换票、MySQL 多副本竞争或浏览器业务验收通过。实际状态见本轮执行记录。

## 登录纠错与继续验证（2026-11-16）

Saber采用四角星SVG登录标识。发送请求可携带原transaction用于返回修改后的继续验证；Auth仍检查新图形码和当前密码，再校验事务的租户、用户、用途、邮箱、修订、密码摘要、挑战、有效期和错误次数。响应reused=true时沿用原邮件码，retryAfterSeconds表示实际收件邮箱剩余发送冷却；不续期、不重置次数、不新发邮件。真正重发省略transaction，继续遵守服务端邮箱限频并替换旧事务。

错误密码后可立即改正重试，仍受IP、租户和密码失败次数限制。前端返回修改时清除密码及输入验证码，只在同一组件上下文保留原事务；更换上下文或退出清除。需要配套更新Auth、Gateway及Saber，Proto/OpenAPI已同步扩展，无数据库迁移。登录UI真实收件及三视口验收仍由目标环境执行。
