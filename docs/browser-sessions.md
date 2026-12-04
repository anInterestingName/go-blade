# 固定期限浏览器会话发布说明

2026-11-17：本地 JWT 首轮实现，普通24小时、保持30天、短Token最长15分钟，刷新不顺延。功能默认关闭。OIDC继续原public SPA + PKCE策略，不提供本期长期选项。

## 配置与顺序

1. 备份共享数据库，应用包括 `000016_browser_sessions.up.sql` 在内的待执行增量迁移；不从旧Token回填会话。部署兼容的Auth、System、Gateway，Auth gRPC仅允许可信内网访问。
2. 浏览器与Gateway使用HTTPS同源反向代理，优先 `/api`。生产必须保留浏览器Origin或同源Referer；使用 `Referrer-Policy: no-referrer`、跨站域名或第三方Cookie限制时先验收初始化请求。内部RPC地址不作为Cookie域。
3. Gateway配置精确 `CORSAllowedOrigins`，例如 `https://admin.example.test`，无路径/末尾斜杠/通配符；设置所有副本共享、独立随机且至少32字节的 `BrowserSession.CSRFSecret`。`Development: false`。设置 `BrowserSession.Enabled: true`，并在Auth设置 `Auth.BrowserSessionEnabled: true`、`Auth.BrowserSessionPolicyVersion: 1`。
4. 在隔离环境/测试租户验证，再推广。当前开关是部署级，不提供逐租户白名单；若需同部署灰度，应在后续增加服务端租户能力策略后再扩大范围。
5. 发布Saber session v2。旧localStorage会话和可读Token Cookie清理，要求一次完整重登。注册/首次绑定不创建会话。显式关闭能力时普通旧登录仍可使用短Access Token，但前端丢弃Refresh Token，到期完整重登；服务故障不触发此兼容分支。

生产Cookie为 `__Host-blade-session`，HttpOnly、Secure、SameSite=Lax、Path=/、无Domain。普通会话不设Max-Age/Expires；记忆会话仅设剩余期限。CSRF Cookie同样为HttpOnly，与当前会话Cookie通过HMAC绑定。所有session响应no-store、正文16KiB有界（在审计前限制）。OPTIONS及实际响应使用同一来源白名单。原任意Origin凭据回显已取消；Auth直连缺省不提供凭据跨域。

本机调试可显式设置 `Development: true`，且白名单全部为HTTP回环来源，使用 `blade-session-dev` 独立Cookie名称；不能用于生产。无需也不得向浏览器暴露Auth内部credential字段。

## 安全变更与退出

System密码更新/重置、管理员改密、账号安全修改/删除与安全修订在同一UPDATE内写入；Auth已有邮箱绑定/恢复使用email_revision。刷新以租户→用户→会话行锁顺序读取权威状态、修订、密码摘要、当前角色与邮箱资格。严格策略升级也必须提升单调的BrowserSessionPolicyVersion。已消费摘要保留至绝对期限，不匹配随机verifier不会撤销族。

取消保持复用退出：撤销当前族并清Cookie；已知短Token加入现有黑名单。跨进程即时黑名单依赖可用共享Redis；未列入黑名单的短Token仍可能有效至exp，新浏览器通道最多15分钟，不承诺所有存量Token瞬时下线。

Saber所有Cookie变更共用Web Locks，长期凭据不进localStorage/sessionStorage/JSON/广播。短Token仅标签页sessionStorage。退出失败或轮换响应不明时保留禁止自动恢复意图，联网/下次显式登录先撤销，不假装前端能删除HttpOnly Cookie。无可靠协调能力时普通登录仍可用，到期重登，不自动轮换/重启恢复。

## 回退与清理

先在入口停止新登录及刷新，保留退出入口完成可确认撤销；由运维在共享数据库撤销本批浏览器族，然后关闭两端开关并回退应用。全量撤销新浏览器族的专用操作为：

```sql
UPDATE blade_auth_browser_session SET revoked_at = UNIX_TIMESTAMP() WHERE revoked_at = 0;
```

执行前确认目标数据库及回退范围；若只回退特定用户/租户，必须追加owner_tenant/user_id条件。不得减少安全修订、还原旧持久化Token或提前删除未到期消费摘要。过期摘要/会话可按索引小批量清理；本轮没有自动清理任务，需按容量安排运维清理。

## 证据与待验收

工程记录：[execution.md](../.scratch/remember-login/execution.md)。真实MySQL/Redis使用本轮新建的专用临时容器，结束已移除，未变更业务库。完整目标验收见Saber `doc/test/TEST-REQ-2026-022-browser-sessions.md`，包括HTTPS重启、多标签、Chrome/Edge/Firefox原生密码库、真实邮件/Hydra与两个独立Gateway进程。原生浏览器保存/更新/填充尚未执行，不能由DOM/Node测试代替。

2026-11-17本机启用记录：用户已明确确认启用当前开发环境，dev-go Nacos与默认租户注册参数已更新，000016已在本机开发库应用，Auth/Gateway由用户手动启动。只读公开接口确认两项enabled均true。deploy/nacos/dev-go模板体现本机开关及回环来源，实际随机CSRF密钥仅在Nacos中保存；新环境发布模板前必须安全注入密钥。生产普通配置默认值未改变。
