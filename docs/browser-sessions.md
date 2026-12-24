# 固定期限浏览器会话发布说明

2026-12-08 更新（WO-BS-02 / WO-BS-03）：为浏览器会话凭据轮换引入**30 秒单次旧凭据宽限窗口**（`Auth.BrowserSessionGraceSeconds`，默认 `30`、`<=0` 禁用、上限 `60`），配合 `000032_browser_session_grace_window.up.sql` 新增的 `prev_credential_digest` 与 `grace_until` 字段，在网络丢包或刷新响应未落盘时允许同一旧凭据在宽限期内恢复轮换一次而不误杀会话族；同时严格保持多步单次消费与重放撤销不变式。

2026-12-04 更新：各环境标准配置模板（已收口至 `deploy/nacos/base/{auth,gateway}-api.yaml` 与 `deploy/nacos/overlays/{dev,compose,prod}/`）已统一收敛为默认启用 `BrowserSession`（`dev` 启用 `Development: true` 回环调试，`prod` 强制 `Development: false` 与 `__Host-blade-session` 同源安全 Cookie），网关在生产模式缺少或不足 32 字节 `BLADE_CSRF_SECRET` 时启动阶段 Fail-Fast 报错拒绝降级；`services/auth` 已内置基于 `pkg/job` 与 `pkg/lock` 的分布式过期会话定时小批量清理任务。

2026-11-17：本地 JWT 首轮实现，普通24小时、保持30天、短Token最长15分钟，刷新不顺延。OIDC继续原public SPA + PKCE策略，不提供本期长期选项。

## 配置与顺序

1. 备份共享数据库，应用包括 `000016_browser_sessions.up.sql` 与 `000032_browser_session_grace_window.up.sql` 在内的待执行增量迁移（滚动升级时**必须先完成 `000032` 表结构迁移，再发布引用新列的 Auth 服务版本**）；不从旧Token回填会话。部署兼容的Auth、System、Gateway，Auth gRPC仅允许可信内网访问。
2. 浏览器与Gateway使用HTTPS同源反向代理，优先 `/api`（参考 [单域名 Nginx 模板](../deploy/ingress/nginx-single-domain-https.conf)、[HTTP 反代模板](../deploy/ingress/nginx-single-domain.conf) 与 [K8s 单域名 Ingress](../deploy/k8s/05-ingress.yaml)，`/` 转发 Saber 静态站点，`/api/` 剥离前缀转发内网 `service-gateway:8080` 并显式配置 `proxy_buffering off` 与长读超时以兼容 SSE 实时流）。后端 `service-gateway` 及 7 个微服务禁止暴露公网端口。生产必须保留浏览器Origin或同源Referer；使用 `Referrer-Policy: no-referrer`、跨站域名或第三方Cookie限制时先验收初始化请求。内部RPC地址不作为Cookie域。
3. Gateway配置精确 `CORSAllowedOrigins`，例如 `https://admin.example.com`，无路径/末尾斜杠/通配符；通过环境变量 `BLADE_CSRF_SECRET`（Secret 注入）设置所有副本共享、独立随机且至少32字节的 `BrowserSession.CSRFSecret`，`Development: false`（缺失或不足 32 字节时 Gateway 启动阶段直接 Fail-Fast 退出，不静默降级）。设置 `BrowserSession.Enabled: true`，并在Auth设置 `Auth.BrowserSessionEnabled: true`、`Auth.BrowserSessionPolicyVersion: 1`、`Auth.BrowserSessionGraceSeconds: 30`（省略默认 30 秒，`<=0` 关闭宽限回归严格模式，超过 60 秒按 60 秒封顶）。
4. 在隔离环境/测试租户验证，再推广。当前开关是部署级，不提供逐租户白名单；若需同部署灰度，应在后续增加服务端租户能力策略后再扩大范围。
5. 发布Saber session v2。旧localStorage会话和可读Token Cookie清理，要求一次完整重登。注册/首次绑定不创建会话。显式关闭能力时普通旧登录仍可使用短Access Token，但前端丢弃Refresh Token，到期完整重登；服务故障不触发此兼容分支。

生产Cookie为 `__Host-blade-session`，HttpOnly、Secure、SameSite=Lax、Path=/、无Domain。普通会话不设Max-Age/Expires；记忆会话仅设剩余期限。CSRF Cookie同样为HttpOnly，与当前会话Cookie通过HMAC绑定。所有session响应no-store、正文16KiB有界（在审计前限制）。OPTIONS及实际响应使用同一来源白名单。原任意Origin凭据回显已取消；Auth直连缺省不提供凭据跨域。

本机调试可显式设置 `Development: true`，且白名单全部为HTTP回环来源，使用 `blade-session-dev` 独立Cookie名称；不能用于生产。无需也不得向浏览器暴露Auth内部credential字段。

## 安全变更与退出

System密码更新/重置、管理员改密、账号安全修改/删除与安全修订在同一UPDATE内写入；Auth已有邮箱绑定/恢复使用email_revision。刷新以租户→用户→会话行锁顺序读取权威状态、修订、密码摘要、当前角色与邮箱资格。严格策略升级也必须提升单调的BrowserSessionPolicyVersion。已消费摘要保留至绝对期限，不匹配随机verifier不会撤销族。

### 30 秒单次旧凭据宽限窗口

为避免网络中断或刷新响应丢失导致正常浏览器被误撤销，Auth 在 `Auth.BrowserSessionGraceSeconds`（默认 `30` 秒，上限 `60` 秒，`<=0` 禁用）开启时执行以下单次宽限逻辑：

- **正常轮换（`V_n -> V_{n+1}`）**：记录 `V_n` 至 `blade_auth_session_consumed`，并在 `blade_auth_browser_session` 上保存 `prev_credential_digest = digest(V_n)`、`grace_until = min(now + graceSeconds, absolute_expires_at)`。若客户端随后正常使用 `V_{n+1}` 轮换至 `V_{n+2}`，宽限槽位被覆盖为 `V_{n+1}`，`V_n` 立即失去宽限资格。
- **宽限期内单次恢复（`V_n -> V_{n+2}`）**：在 `revoked_at = 0`、`absolute_expires_at > now`、`now <= grace_until` 且未发生任何安全/策略变更（经 `checkOwner` 校验）前提下，允许使用 `prev_credential_digest` 对应的 `V_n` 刷新一次；本次轮换将丢失的 `V_{n+1}` 写入 `blade_auth_session_consumed`，签发全新 `V_{n+2}`，并立即清空 `prev_credential_digest = ''` 与 `grace_until = 0`（**One-Shot**）。
- **重放与越界撤销**：第 2 次使用 `V_n`、超时（`now > grace_until`）使用 `V_n`、或后续任何时刻使用已被替代的 `V_{n+1}`，均命中 `blade_auth_session_consumed` 并立即撤销整个会话族（`revoked_at = now` 并清空宽限字段）；登出（`Logout`）不走宽限分支，凭当前或已消费凭据直接撤销族。

取消保持复用退出：撤销当前族并清Cookie；已知短Token加入现有黑名单。跨进程即时黑名单依赖可用共享Redis；未列入黑名单的短Token仍可能有效至exp，新浏览器通道最多15分钟，不承诺所有存量Token瞬时下线。

Saber所有Cookie变更共用Web Locks，长期凭据不进localStorage/sessionStorage/JSON/广播。短Token仅标签页sessionStorage。退出失败或轮换响应不明时保留禁止自动恢复意图，联网/下次显式登录先撤销，不假装前端能删除HttpOnly Cookie。无可靠协调能力时普通登录仍可用，到期重登，不自动轮换/重启恢复。

## 回退与清理

先在入口停止新登录及刷新，保留退出入口完成可确认撤销；由运维在共享数据库撤销本批浏览器族，然后关闭两端开关并回退应用。全量撤销新浏览器族的专用操作为：

```sql
UPDATE blade_auth_browser_session SET revoked_at = UNIX_TIMESTAMP() WHERE revoked_at = 0;
```

执行前确认目标数据库及回退范围；若只回退特定用户/租户，必须追加owner_tenant/user_id条件。不得减少安全修订、还原旧持久化Token或提前删除未到期消费摘要。

### 分布式自动定时清理（`services/auth`）

`services/auth` 在启动时自动注册基于 `pkg/job.Scheduler` 与 `pkg/lock` 分布式互斥锁（锁键 `blade:job:lock:auth-browser-session-cleanup`）的周期清理任务，并接入 `lifecycle.Manager` 在 `PhaseBackgroundWorker` 阶段优雅停止：

- **清理配置（`Auth.BrowserSessionCleanup`）**：默认开箱启用（`Enabled: true`）、周期 `IntervalSeconds: 3600`（1 小时）、单批 `BatchSize: 500`、单轮每表最大批次数 `MaxBatchesPerRun: 20`、到期缓冲 `GracePeriodSeconds: 3600`（1 小时）；无数据库或显式关闭时安全跳过。
- **索引与安全不变式**：
  - 按 `idx_session_expiry`（`absolute_expires_at`）分批物理删除 `blade_auth_browser_session` 中 `absolute_expires_at <= now - gracePeriod` 的记录；
  - 按 `idx_consumed_expiry`（`expires_at`）分批物理删除 `blade_auth_session_consumed` 中 `expires_at <= now - gracePeriod` 的记录；
  - **严禁提前删除**未到期的正常会话、未到期的已撤销会话族（`revoked_at > 0` 且 `absolute_expires_at > now`）及未到期的已消费摘要（`expires_at > now`），确保原会话绝对期限内的重放检测与撤销语义持续生效。 [清理实现源码](../services/auth/internal/logic/session_cleanup.go)

## 证据与待验收

真实MySQL/Redis使用本轮新建的专用临时容器，结束已移除，未变更业务库（历史验证记录，完整过程日志留存于本地归档目录）。完整目标验收见Saber `doc/test/TEST-REQ-2026-022-browser-sessions.md`，包括HTTPS重启、多标签、Chrome/Edge/Firefox原生密码库、真实邮件/Hydra与两个独立Gateway进程。原生浏览器保存/更新/填充尚未执行，不能由DOM/Node测试代替。

2026-11-17本机启用记录：用户已明确确认启用当前开发环境，dev-go Nacos与默认租户注册参数已更新，000016已在本机开发库应用，Auth/Gateway由用户手动启动。只读公开接口确认两项enabled均true。当前仓库对应零密钥模板（`deploy/nacos/base/` 与 `deploy/nacos/overlays/dev/`）体现本机开关及回环来源，实际随机CSRF密钥一律由部署环境变量安全注入，Nacos模板不保存任何真实密钥。
