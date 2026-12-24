# 租户运行时受管配置（`pkg/settings`）新业务接入指南

本指南说明如何在新增微服务或已有业务域中声明、鉴权、读写并验收租户级运行时受管配置，确保无需重启服务、无内存多副本漂移、无参数键名碰撞。

## 1. 设计原则

1. **强类型、版本化契约优先**：设置声明集中定义在 `api/proto/<domain>/v1/`，经 `pkg/settings` 统一校验，禁止通过 `/blade-system/param/*` 或手拼 `"settings.*"` SQL 直接读写。
2. **命名空间隔离与白名单**。每个设置键名格式为 `<namespace>.<segment>[.<segment>...]`，使用小写字母、数字和下划线。System 核对通过 OAuth2 认证的调用服务及其获准的命名空间。
3. **显式读模式区分**：
   - `settings.ReadCached`：允许共享 Redis 短缓存（上限 30 秒，无进程内数据副本，写提交后立即失效），适合页面展示或高 QPS 非资金决策读取。
   - `settings.ReadAuthoritative`：强制穿透缓存直连权威数据库读取，适合止损拦截、资金或额度放行等必须即时收敛的关键写路径，且在依赖异常时 fail-closed 拒绝新增操作。

## 2. 接入步骤（以第二命名空间 `demo.feature.enabled` 为例）

### 2.1 在契约层声明设置与权限

在 `api/proto/<domain>/v1/settings.go`（例如 `api/proto/demo/v1/settings.go`）集中声明：

```go
package demov1

import "github.com/go-blade/pkg/settings"

const (
	// KeyDemoFeatureEnabled 标识示例业务开关的受管设置键名。
	KeyDemoFeatureEnabled = "demo.feature.enabled"
	// PermissionDemoSettingsView 允许查看示例受管设置。
	PermissionDemoSettingsView = "demo:settings:view"
	// PermissionDemoSettingsEdit 允许修改示例受管设置。
	PermissionDemoSettingsEdit = "demo:settings:edit"
)

// DemoFeatureEnabled 声明 demo 命名空间下的布尔功能开关契约。
var DemoFeatureEnabled = settings.Definition{
	Key:              KeyDemoFeatureEnabled,
	Namespace:        "demo",
	Scope:            settings.ScopeTenant,
	Type:             settings.TypeBool,
	DefaultBool:      false,
	DefaultReadMode:  settings.ReadCached,
	AllowedReadModes: []settings.ReadMode{settings.ReadCached, settings.ReadAuthoritative},
	ViewPermission:   PermissionDemoSettingsView,
	EditPermission:   PermissionDemoSettingsEdit,
	DisplayName:      "示例特性开关",
	Description:      "控制当前租户是否启用 Demo 特性",
}
```

### 2.2 在 `System` 注册声明与调用方白名单

1. 将 `demov1.SettingsDefinitions()...` 纳入 `services/system/internal/server/settings.go` 的 `DefaultSettingsRegistry()`。
2. 在 `services/system/internal/server/business_access.go` 允许精确查询上述 `PermissionDemoSettings*`（并新增迁移登记菜单与动作按钮，同步 `deploy/sql/02_seed_data.sql`）。
3. 在 `System` 配置文件 `RuntimeSettings.Callers` 中登记调用方逻辑服务名、允许命名空间及可选租户白名单（服务间身份统一由 Nacos `BLADE_RPC` 装配的 Hydra 机器 JWT 承载，不再使用静态 `CredentialFile`）；同时在 [settings.proto](../api/proto/settings/v1/settings.proto) 的 `GetRuntimeSetting` `rpc.callers` 中登记新调用方、重新生成 Protobuf 桩并执行 `go run ./scripts/sync-rpc-policies.go -write` 更新 [RPC 权限清单](../deploy/rpc/policies.json)，再运行 `rpc-bootstrap` 同步 Hydra 机器客户端的受众、方法 scope 与租户授权：

```yaml
RuntimeSettings:
  CacheTTL: 30s
  Callers:
    - Caller: service-demo
      Namespaces: [demo]
      TenantIDs: ["000000"]
```

### 2.3 在业务微服务使用类型化读取客户端

复用已有的 `System` gRPC 连接通过 `settings.NewClientFromConn(conn, settings.ClientConfig{})`（或基于 `settingsv1.SettingsServiceClient` 存根通过 `settings.NewClient(stub, settings.ClientConfig{})`；若尚未建立连接则先通过 `rpc.DialWithConfig` 拨号）构造 `settings.Client`，并在关键入口传入经过身份校验的 `context.Context`：

```go
res, err := demoSettingsClient.GetBool(ctx, demov1.DemoFeatureEnabled, settings.ReadAuthoritative)
if err != nil {
	// 关键路径 fail-closed：返回 codes.Unavailable 等可观测错误，不降级放行未知状态
	return nil, status.Error(codes.Unavailable, "功能配置暂不可读取，请稍后重试")
}
if !res.Value {
	return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsConflict, "当前租户未开启 Demo 功能"))
}
```

> 安全约束：`ctx` 必须同时携带一致的 `tenant.FromTenant(ctx)` 与 `jwt.FromClaims(ctx).TenantID`，否则客户端与 `System` 服务端均会直接拒绝。

### 2.4 网关路由与 Saber 独立页面

- 网关侧在 `services/gateway/internal/handler/` 复用 `svcCtx.SettingsClient` 与 `settings.NewClient(...)`：
  - 将路径加入 `routes.go` 的实时精确权限加载逻辑；
  - 对更新请求启用 `strictJSON()`（只接受严格布尔与非负整数 `expectedVersion`）及 `rpc.WithoutRetry()`；
  - 将 `settings.ErrVersionConflict` 映射为 `48302` 冲突提示，触发客户端权威刷新恢复。
- 前端 Saber 在 `src/views/settings/features.vue`（及独立设置页 `general.vue` / `security.vue` / `legal.vue`）使用 `<page-container layout="content">` 实现无权限 / 只读 / 可编辑三态与并发冲突恢复，不接入 `/system/param`。

## 3. 验收清单

- 新键声明在 `NewRegistry` 下通过重复键与命名空间格式校验。
- 跨命名空间调用方（例如用 `service-vpn` 机器身份读取 `demo.feature.enabled` 或反之）返回 `PermissionDenied`。
- 传统参数接口 `ListParams`/`SaveParam`/`DeleteParams` 对 `settings.*` 保持隔离。
- 至少覆盖多副本共享 Redis 失效、版本冲突 `48302`、以及配置依赖异常时关键业务 path fail-closed 的自动化集成测试。

[数据库与发布回退说明](database/runtime-settings.md) · [VPN 受管设置集成测试](../services/vpn/internal/server/operator_grant_settings_integration_test.go) · [System 多副本 Redis 集成测试](../services/system/internal/server/settings_redis_integration_test.go)

## 4. 商城与 VPN 的多项设置

- 管理前端通过 `GET /blade-commerce/settings/list` 与 `GET /blade-vpn/settings/list` 获取有序数组。缺省读共享缓存。使用 `mode=authoritative` 查询 MySQL 权威值。共享缓存上限为 30 秒，更新提交后使缓存失效。失效重试耗尽时更新成功，缓存值至 TTL 到期收敛，业务判定继续使用权威值。
- 使用 `POST /blade-commerce/settings/item` 或 `POST /blade-vpn/settings/item` 提交 `{key, enabled, expectedVersion}`。首次显式写入使用缺省记录的版本 0。遇到 48302 后重新加载权威版本并确认，保持逐项保存。网关在鉴权前设置 `Cache-Control: no-store`。
- 运行时用户读取使用 `GetBool`，要求获准的用户委托及一致租户。VPN 履约通过 `GetServiceBool` 读取允许机器主体访问的配置。调用方必须提交显式租户并使用包含该租户授权的机器 JWT。机器路径拒绝携带用户 Metadata。
- 受保护部署在 System 的 `RuntimeSettings.Callers` 中为 `service-commerce` 授权 `commerce`、`commerce-roster`，为 `service-vpn` 授权 `vpn`，为 `service-auth` 授权 `auth`。Commerce、VPN 与 Auth 均复用 `Upstreams.System` 连接与公共 OAuth2 机器令牌源访问 `SettingsService`。方法 scope 由 `.proto` 编译至 [RPC 权限清单](../deploy/rpc/policies.json)，内置机器客户端的获准租户由 `rpc-bootstrap` 按环境 `-tenants` / `BLADE_RPC_TENANTS` 直接同步至 Hydra 与 Nacos `BLADE_RPC`（不写入业务客户端目录 `blade_auth_client`）。按需用 `TenantIDs` 进一步限制接收方的租户范围。 [部署配置](../deploy/nacos/base/system-api.yaml) · [内网 RPC](rpc-oauth2.md)

## 5. 统一系统设置中心：认证开关与结构化设置文档（`REQ-2026-055`）

平台采用「布尔功能总闸 + 结构化设置文档」双层模型，均统一由 `services/system` 的 `SettingsService` 托管并同事务写入 `blade_setting_audit`：

### 5.1 认证运行时开关（`auth` 命名空间）

在 [api/proto/auth/v1/settings.go](../api/proto/auth/v1/settings.go) 声明 3 项租户级布尔开关（权限码 `auth:settings:view` / `auth:settings:edit`，允许机器主体读取）：

| 配置键 | 默认值 | 读模式分层 | 关闭业务码 | 说明 |
| --- | :---: | --- | :---: | --- |
| `auth.register.enabled` | `false` | `GetRegisterConfig` 用 `ReadCached`；`Register`/`CheckRegistration`/`SendRegistrationCode` 用 `ReadAuthoritative` | `48310` (`AuthRegisterDisabled`) | 彻底替代历史 `blade_param.account.registerUser`（由 `000033` 迁移并软删）与废弃静态项 `Auth.RegisterEnabled` |
| `auth.password_reset.enabled` | `true` | `GetEmailLoginConfig` 用 `ReadCached`（叠加邮件就绪态）；`SendPasswordResetCode`/`ConfirmPasswordReset` 用 `ReadAuthoritative` | `48311` (`AuthPasswordResetDisabled`) | 与租户邮件发信就绪状态共同决定自助找回密码可用性 |
| `auth.login.remember_enabled` | `true` | `GetBrowserSessionConfig` 用 `ReadCached`；`LoginBrowserSession` 用 `ReadAuthoritative` | `48312` (`AuthRememberLoginDisabled`) | 与部署开关 `BrowserSessionEnabled` 双重门控；关闭后仅禁止新建持久会话，不影响已有会话刷新与登出 |

- **机器上下文与 Fail-Closed**：`services/auth` 所有访客/未登录态请求均经 `authmail.MachineRPCContext(ctx, tenantID)` 剥离用户 Claims 与用户元数据、携带显式租户及 Hydra 机器 JWT（`scope: blade.rpc.system.runtime-settings`）。配置客户端未就绪或上游不可用时，公开配置探测 fail-closed 返回 `false`，写/敏感路径 fail-closed 返回 `codes.Unavailable`。
- **跨模块聚合管理入口**：管理端通过 `GET /blade-settings/features`（按当前角色实时精确权限码裁剪，返回 `domain`、`highRiskClose`、`canEdit`）与 `POST /blade-settings/features/item`（按目标键 `EditPermission` 实时复核并携带 `expectedVersion`）统一管理 `auth`/`commerce`/`vpn` 全部开关；同时保留 `/blade-auth/settings/{list,item}`、`/blade-commerce/settings/{list,item}` 与 `/blade-vpn/settings/{list,item}` 兼容路由。

### 5.2 结构化设置文档（`blade_system_setting_doc`）

针对多字段、嵌套结构的租户配置，避免强塞扁平 `blade_param`，由 `000033_system_settings_center.up.sql` 新增独立表 `blade_system_setting_doc`（`JSONB` + `lock_version` + 部分唯一索引 `uk_system_setting_doc_tenant_group (tenant_id, group_key) WHERE is_deleted = 0`，遵守零外键/零业务 CHECK/零触发器/零生成列红线）：

- **`general`**（`system:settings:general:{view,edit}`）：站点品牌、租户默认外观布局（前端遵循 `个人偏好 > 租户默认 > 静态默认`）与页脚备案；`logoUrl`/`icpUrl` 仅允许空或 `http(s)://`。
- **`legal`**（`system:settings:legal:{view,edit}`）：登录/注册页条款展示开关、注册强勾选开关与服务协议/隐私政策（受控 Markdown ≤ 20000 字符或非 dev 仅 `https://` 外链）。
- **`auth_security`**（`system:settings:security:{view,edit}`）：按租户动态生效的防爆破与密码长度策略，服务端与 `services/auth` 双重夹紧硬边界 `maxLoginAttempts ∈ [3, 20]`、`lockDurationMinutes ∈ [5, 120]`、`passwordMinLength ∈ [8, 32]`（异常保守回退 `(5, 15min, 8)`），通过内部机器 RPC `GetRuntimeAuthSecurityPolicy` 向 `auth` 下发，驱动多租户动态 `LoginProtector`（脱离包级单例）与注册/重置密码最小长度校验。
- **管理端与公开接口**：管理端经 `GET/POST /blade-settings/doc/{group}` 读写（错误码 `48307 SettingDocNotFound` / `48308 SettingDocInvalid` / `48309 SettingDocConflict`，写提交强制 `rpc.WithoutRetry()` 并在提交后立即经 Lua 栅栏失效 ≤30s Redis 缓存）；访客端经匿名白名单接口 `GET /blade-system/public/site-config` 仅读取 `general` + `legal` + `docVersions`，绝不泄露 `auth_security` 或审计字段。
- **部署红线保留项**：JWT/HMAC/Keyring 密钥、Hydra 凭据、`LegacyUserIdentity`、`PasswordEmailRequired`、`BrowserSessionEnabled`、`CORSAllowedOrigins`、`TrustedProxyCIDRs`、`VPN.AllowedOrigins`、River 调度与日志留存清理配置仍保留在 Nacos/环境变量中，不开放至管理端 UI。

[System 配置示例](../deploy/nacos/base/system-api.yaml) · [Auth 配置示例](../deploy/nacos/base/auth-api.yaml) · [Auth dev 覆盖](../deploy/nacos/overlays/dev/auth-api.yaml) · [OpenAPI](../api/openapi/openapi.yaml)
