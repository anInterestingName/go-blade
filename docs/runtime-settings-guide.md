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
- 前端 Saber 在 `src/views/<domain>/settings.vue` 使用 `<basic-container>` 与 `ListPanel` 实现无权限 / 只读 / 可编辑三态与并发冲突恢复，不接入 `/system/param`。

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
- 受保护部署在 System 的 `RuntimeSettings.Callers` 中为 `service-commerce` 授权 `commerce`、`commerce-roster`，为 `service-vpn` 授权 `vpn`。Commerce 和 VPN 的 `Settings: {}` 启用公共 OAuth2 运行时客户端。方法 scope 由 `.proto` 编译至 [RPC 权限清单](../deploy/rpc/policies.json)，内置机器客户端的获准租户由 `rpc-bootstrap` 按环境 `-tenants` / `BLADE_RPC_TENANTS` 直接同步至 Hydra 与 Nacos `BLADE_RPC`（不写入业务客户端目录 `blade_auth_client`）。按需用 `TenantIDs` 进一步限制接收方的租户范围。 [部署配置](../deploy/nacos/compose/system-api-dev.yaml) · [内网 RPC](rpc-oauth2.md)

[System 配置示例](../deploy/nacos/dev/system-api-dev.yaml) · [OpenAPI](../api/openapi/openapi.yaml)
