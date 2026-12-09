# 登录纠错与邮箱注册优化发布记录

后续的邮箱账号与密码登录规则、全站查重和存量切换见[邮箱账号发布与回退](email-account-rollout.md)。

2026-11-17。关联[Saber REQ-2026-023](../../Saber/doc/requirements/REQ-2026-023-registration-experience.md)、[数据库设计](../../Saber/doc/design/DB-REQ-2026-023-registration-experience.md)、[10项待执行手工验收](../../Saber/doc/test/TEST-REQ-2026-023-registration-experience.md)。首轮实现及工程检查完成，本机dev-go开发库已按用户授权应用000017，详见末节。完整业务验收未执行，未创建Git提交或修改运行配置，应用由用户自行重启。

## 行为变化

- 普通登录失败、邮箱凭据错误、返回修改及修正账号保留密码。验证码/事务失效与密码清理分离；跨租户/认证方式/挑战、成功或卸载仍清理。注册失败也保留两次密码。
- 保持登录继续采用既有固定30天HttpOnly Cookie会话，帮助说明明确不依赖Google账号或浏览器密码库，能力和Web Locks守卫保持。
- 新注册要求邮箱与专用邮件码，成功在一个事务内消费证明、创建账号并建立邮箱绑定，返回LOGIN，不再要求新用户补绑。注册不创建登录会话，历史用户补绑入口保留。
- 账号和邮箱在注册输入失焦时检查可用性；重复、失败显示字段提示，忽略晚到结果。提交仍复核并由数据库最终约束。

## 契约与限制

新增POST /blade-auth/register/check、POST /blade-auth/register/email/send，Register新增email、email_code（兼容emailCode）、transaction。检查请求只含tenant_id、field、value，客户端IP由入口覆盖；查重每IP/租户每分钟30/300次，与发信窗口隔离。

注册邮件码绑定租户、规范化账号、邮箱，5分钟、最多5次错误、单次消费；与登录和绑定用途隔离。随机事务和邮件码只保存摘要，发送复用有界队列，失败回调按nonce删除本批证明。

账号名与非空资料邮箱在同租户未删除账号内分别唯一；已验证登录身份保持既有绑定表唯一约束。资料邮箱与已验证身份继续独立，资料变更不自动成为登录邮箱。修改本人原值、跨租户、软删除后复用按原语义处理。

注册和登录复用实际收件邮箱的发送限频，因此刚注册后获取登录邮件码可能需等待60秒窗口结束；不能用注册证明绕过完整登录认证。

## 发布顺序

1. 备份隔离/目标MySQL8库。执行以下只读检查，对重复数据由数据负责人确认处理，禁止自动合并账号。

```sql
SELECT tenant_id, LOWER(TRIM(account)) AS normalized, COUNT(*) AS total
FROM blade_user WHERE is_deleted = 0
GROUP BY tenant_id, LOWER(TRIM(account)) HAVING COUNT(*) > 1;

SELECT tenant_id, LOWER(TRIM(email)) AS normalized, COUNT(*) AS total
FROM blade_user WHERE is_deleted = 0 AND TRIM(email) <> ''
GROUP BY tenant_id, LOWER(TRIM(email)) HAVING COUNT(*) > 1;
```

2. 通过既有迁移器应用000017_registration_identity_unique.up.sql。单条MySQL8 ALTER扩展email到254、添加两个存储生成列及唯一索引；存在重复时整条DDL失败，不删数据。保留历史迁移文件与校验和。
3. 发布Auth、System、Gateway，再发布Saber。开放注册的环境须已有可用邮件配置；旧客户端缺少邮箱证明会被拒绝。重启服务后才能加载代码变化；本次未重启用户进程。
4. 在隔离租户执行10项手工验收，覆盖真实收件、浏览器、三档视口、并发、历史账号及MySQL迁移。确认后再推广。

回退先关闭自助注册并回退应用，保留安全唯一约束及邮箱长度，不能恢复未验证注册旁路。确需移除索引/生成列时由运维按数据库设计执行，不能收缩邮箱列造成截断。

## 已执行工程检查

| 检查 | 结果 |
| --- | --- |
| scripts/check.ps1，全8模块 | gofmt与go vet全部通过；7个实现模块全部go test通过，API模块按契约策略执行vet。报告：[modules.json](../dist/registration-check/run-20261117-081445-197/modules.json) |
| scripts/check-proto.ps1 | 固定工具版本重新生成与所有stubs一致 |
| OpenAPI | 实际路由/方法、访问策略和内部引用覆盖通过 |
| 注册后端隔离测试 | 必需邮箱证明、注册成功即绑定、重放、账号/邮箱/租户隔离、到期、5次错误、投递失败清理与绑定写入失败完整回滚通过 |
| 唯一性 | System维护入口规范化/重复/本人原值/跨租户/软删除检查通过；SQLite等价表达式唯一索引检查通过 |
| Saber test:session | 34项通过，包含7项新增注册/查重/普通登录回归与已调整的邮箱重试检查 |
| Saber test:oidc | 17项通过 |
| Saber type-check / build:prod | 通过；构建保留既有bundle体积、动态导入与第三方注释提示 |
| integration构建 | 带integration标签、run为空选择器的编译通过；没有执行真实业务验收 |

SQLite迁移测试仅对000017使用等价表达式索引。下述本机迁移已实际执行MySQL原始DDL并验证结构；真实并发、重复历史数据导致DDL失败、真实邮箱和浏览器验收仍待执行。10项完整手工用例保持未执行，需求保持开发中。

## 2026-11-17 本机开发库迁移

用户明确要求应用数据库迁移，应用由用户自行重启。通过当前Nacos dev-go/DEFAULT_GROUP加载Auth与System配置，两者实际数据源一致，为127.0.0.1:3306/blade_go；本机容器springblade-mysql运行MySQL 8.4.11。

迁移前校验历史脚本SHA-256全部一致，最新版本000016，唯一待执行项为000017。未删除账号名和非空邮箱的规范化重复分组均为0，未进行数据合并或清理。

完整SQL备份保存在本地忽略备份目录（`blade_go-before-000017.sql`，221899字节，SHA-256为 `6809E8217D726593B59CC55550A08DC491F5D7B99C40CE403C5E5E5CB41AB270`）。备份含业务数据，仅本机保留，不纳入Git。

通过pkg/migration.Runner成功应用000017。回读确认blade_user.email长度254，active_account/active_email均为STORED GENERATED，uk_user_active_account/uk_user_active_email均为两个字段组成的唯一索引。原有2条用户记录在迁移前后的数据SHA-256完全一致；再次运行Runner.Up无新增执行项，台账最新版本为000017。

本轮未重启Auth、System、Gateway或前端，未向真实邮箱发送验证码。后续由用户重启加载新代码，再开展已登记的页面及真实收件验收。临时Nacos配置缓存已清理。

## 后续演进：统一系统设置中心收口（REQ-2026-055）

- **自助注册开关单一事实源**：PostgreSQL 迁移 `000033_system_settings_center.up.sql` 已将各租户历史有效 `blade_param.account.registerUser` 幂等迁移至受管设置键 `settings.auth.register.enabled`（`lock_version = 1`）并逻辑删除旧行；`services/auth` 已彻底移除对 `blade_param.account.registerUser` 的跨服务直查及静态配置 `Auth.RegisterEnabled` 的运行期判定（`deploy/nacos/*/auth-api-*.yaml` 已同步清理）。
- **分层读模式与 Fail-Closed**：`GetRegisterConfig` 改由 `SettingsService`（`ReadCached`）读取 `auth.register.enabled` 与动态 `passwordMinLength`（上游不可用 fail-closed 返回 `enabled=false`）；`CheckRegistration`、`SendRegistrationCode`、`Register` 强制使用 `ReadAuthoritative` 校验开关，关闭时返回业务码 `48310`（`AuthRegisterDisabled`），上游不可用返回 `Unavailable`。
- **找回密码、保持登录与安全策略**：`auth.password_reset.enabled`（`48311`）、`auth.login.remember_enabled`（与 `BrowserSessionEnabled` 双门控，关闭返回 `48312` 且不影响既有会话刷新/登出）以及按租户动态生效的防爆破/密码最小长度策略（`auth_security`）统一由系统设置中心托管，详见 [租户运行时受管配置接入指南](runtime-settings-guide.md)。
