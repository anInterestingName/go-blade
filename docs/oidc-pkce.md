# Saber 可选 OIDC / PKCE 接入（工单52）

2026-11-16 补充：启用 `AUTH_PASSWORD_EMAIL_REQUIRED` 后，新的 Hydra 交互需完成密码与邮箱码联合认证，事务限定当前挑战，历史 skip 不自动接受。协议结构继续沿用本页说明，认证因素、首次绑定及恢复见[两种登录方式部署手册](two-method-login.md)。真实 Hydra 验收仍待执行。

2026-11-10。状态：工程实现与自动检查完成，真实 Hydra / 浏览器待手工验收。用户已确认首期采用 Saber public SPA + PKCE。代码默认不启用 OIDC；现有 HMAC JWT 登录继续可用。ADR-0001 的全局推广仍为 Proposed。

## 交付与边界

- Saber 是 public client，`authorization_code`、`response_type=code`、`token_endpoint_auth_method=none`，仅 S256 PKCE；无 SPA client_secret。
- 登录开始、授权确认、换票和 RP 登出走 Hydra Public API；Saber 的 Login/Consent/Logout 页面通过 Gateway → Auth → Hydra Admin 完成 Challenge。
- 首期请求 `openid profile` 和显式 API audience，不申请 `offline_access`，不储存或轮换 Hydra Refresh Token。到期清理本地会话后重新登录。
- 与原 JWT 共用用户恢复、菜单、权限及租户会话。OIDC 模式由会话标识隔离，不调用原 `/refresh-token`。
- 新增 `GET /blade-auth/oauth/consent`，`POST` 同路径增加 `reject`。API、Proto、生成代码与统一响应同步；Gateway 复用泛型桥接。

## 配置准备

以下地址仅为本地示例。以实际发行者和站点地址统一替换；回调不支持通配符，不能混用 localhost 与 127.0.0.1。本文不自动启动容器、创建远端客户端或部署生产。

1. 使用 `deploy/docker-compose/docker-compose.hydra.yaml` 准备 Hydra。`SABER_PUBLIC_URL` 默认 `http://localhost:2888`，三个交互地址为 `/oidc/login`、`/oidc/consent`、`/oidc/logout`。Hydra Admin 端口仅绑定 loopback。
2. 由受控运维入口注册 `deploy/hydra/saber-spa.json` 中的 public client；这是工单52的独立预注册客户端，不依赖工单32的客户端管理 UI。已有同 ID 时先回读比对，不重复创建或覆盖其他客户端。
3. Auth 的有效配置设置 `Auth.HydraAdminURL: http://localhost:4445`（容器部署使用内网地址）。Auth 数据源使用当前 go-blade 用户/角色表。Gateway 的有效配置设置：

   ```yaml
   Auth:
     JWKSURL: http://localhost:4444/.well-known/jwks.json
     JWKSIssuer: http://localhost:4444/
     JWKSAudience: https://api.go-blade.dev
   ```

   同时保留 AccessSecret 等既有配置。配置了 JWKSURL 但缺少 issuer/audience 的 RSA 令牌将被拒绝；原 HMAC 登录仍由独立校验器处理。使用 Nacos 时修改实际发布的 Gateway/Auth 配置，薄引导文件不会覆盖远端配置。
4. 将 Saber `.env.oidc.example` 的变量合并到目标环境的本地配置，设置 `VITE_OIDC_ENABLED=true`；开发代理应指向可用 Gateway。确认 `VITE_APP_BASE` 与两个回调路径一致。生产使用 HTTPS，并将精确地址登记到 Hydra 客户端和 CORS 白名单；禁止浏览器访问 Admin API。
5. 重新构建/启动前端。登录页输入租户后点击“统一身份登录”，在认证页输入账号密码与验证码，在授权页明确同意或取消。

## 安全与会话行为

| 边界 | 行为 |
| --- | --- |
| redirect | 本地回调精确匹配；Discovery 与 Challenge 只允许配置的 Hydra Public 源；禁止带凭据/fragment 的地址 |
| state / PKCE | 每次使用随机32字节 state、nonce、verifier；verifier 存 sessionStorage；10分钟过期，回调单次消费后立即清除 code/state URL |
| 身份校验 | `jose` 验证两个 Token 的 RS256/JWKS、issuer、各自 audience、exp；ID Token 另验 nonce、iat、azp、sub 及可用时 at_hash |
| BladeClaims | Subject 固定 `<tenant_id>:<user_id>`；Hydra access_token 的业务声明位于 ext；ID/Access/登录所选租户三方一致，ID 使用字符串 |
| API 验签 | Gateway 严格要求 issuer、API audience、exp、访问类别与 Subject 身份绑定，拒绝 ID Token；支持 JWKS key 轮转 |
| Consent | 查询不自动授权；提交 scope 必须是 Hydra 原请求子集；再次查询当前账号/角色，冻结、删除、跨租户失效后拒绝，取消返回 access_denied |
| 到期 | OIDC 不走旧 JWT 刷新；到期、切换登录或主动退出会清除旧登录事务，旧响应不能覆盖新会话 |
| 登出 | 先经 Gateway 黑名单吊销 Access Token，再调用 Hydra Public revocation 与 RP end_session；用户确认 Logout Challenge，返回后校验一次性 state；失败时清理本地会话并显示错误 |

浏览器保留当前会话的访问令牌与用于 RP 登出的 ID Token，沿用 Saber 的版本化存储；这不是 HttpOnly Cookie BFF。XSS 会影响浏览器令牌，部署需维持当前应用的 CSP/脚本与内容安全边界。

Hydra JWT 的 RFC7009 撤销不能替代 Gateway 黑名单。**多个 Gateway 要求共用 Redis 黑名单**；仅进程内回退不能保证跨副本即时注销。Redis 不可用时按既有底座降级语义执行，不能宣称集群立即吊销。登出失败不得写成已结束 Hydra SSO 会话。

## 回退与验证

设置 `VITE_OIDC_ENABLED=false` 并重新构建，停止展示统一身份入口；需要让已有 OIDC 会话立即失效时，同步执行受控撤销/黑名单处置或停用 Gateway JWKS，不能只隐藏按钮。不修改用户表、不新增业务 SQL 迁移；Hydra 使用独立协议数据库。

工程检查：`scripts/check.ps1` 全模块与 `scripts/check-proto.ps1`；Saber `pnpm run type-check`、`pnpm run build`、`pnpm run test:oidc`。协议单元测试使用模拟传输和真实 RSA/JWKS 签名，不能代替真实 Hydra 浏览器验收。

手工用例见 Saber `doc/test/TEST-REQ-2026-019-oidc-pkce.md`：成功、state/nonce/回调篡改、重放、取消、冻结/跨租户、过期、登出和旧 JWT 回归。当前未启动新服务或执行这些业务用例。
