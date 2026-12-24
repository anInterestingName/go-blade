# 商城内部 RPC 与用户鉴权

2026-11-19 按用户确认，Gateway 到 Commerce 沿用现有调用方式。外部请求由 Gateway 统一验证 JWT，内部使用普通 gRPC，通过 `pkg/rpc` 透传 `BladeClaims` 和租户 Metadata。

商城后台和买家接口共用 Gateway RBAC，支持精确 action、全局通配权限及有效超管角色。所有商城 RPC 通过 System 的 `ResolveBusinessAccess` 实时核验租户、账号和角色权限。后台使用统一的合并 DataScope，买家积分、订单与交付仍按本人归属查询。内部身份 Metadata 依赖受控网络入口。

## 配置

Gateway 始终注册商城路由，通过 `CommerceTenantID` 与 `Upstreams.Commerce` 连接商城。Commerce 启动需要经营租户、MySQL、RPC 监听、System 地址和原有卡密密钥。可选 Resource 只需提供有效地址。商城启用开关已退出 Gateway 和 Commerce 配置。

```yaml
# Gateway
CommerceTenantID: "000000"
Upstreams:
  Commerce:
    Target: nacos:///service-commerce

# Commerce（独立配置文件）
OperatingTenantID: "000000"
RpcServer:
  ListenOn: 127.0.0.1:9006
System:
  Target: nacos:///service-system
CardKeyringFile: ../../dist/service-secrets/commerce-card-keyring.yaml
```

业务服务履约通过 [通用契约](../commerce-fulfillment-contract.md) 接入。以下是可选的商城配置示例。

```yaml
FulfillmentProviders:
  membership:
    Name: 会员
    RPC:
      Target: nacos:///service-membership
    TenantIDs: ["000000"]
    SalesEnabled: false
```

所有履约交付方统一通过 `fulfillment.DialOAuth` 与公共 `pkg/rpc` 拦截器携带 Hydra 机器 OAuth2 JWT 调用，不再配置或挂载静态 `CredentialFile`。接入新交付方时需先在对应 `.proto` 契约（参考 [fulfillment.proto](../../api/proto/fulfillment/v1/fulfillment.proto)）声明 `commerce` 对交付方履约方法的目标服务、调用方与动作 scope，重新生成 Protobuf 桩并运行 `go run ./scripts/sync-rpc-policies.go -write` 编译 [RPC 权限清单](../../deploy/rpc/policies.json)，再经 `rpc-bootstrap` 幂等同步至 Hydra 与 Nacos `BLADE_RPC` 分组；交付方在履约 RPC 入站严格校验机器调用方身份（拒绝携带用户 Claims）、方法 scope 及允许访问的租户。销售开关默认关闭（VPN 交付方由运行时受管设置 `commerce.fulfillment.vpn.sales_enabled` 控制），可以独立暂停新兑换。已成交任务继续沿用原路由和机器身份回查，待存量结束后再撤下交付方注册。

## 部署切换

仓库 `deploy/nacos/base/` 与 `deploy/nacos/overlays/{dev,compose,prod}/` 模板已统一收敛为零密钥分层配置与 Nacos `BLADE_RPC` 单通道机器 OAuth2 鉴权（彻底移除旧静态共享密钥 `blade-service-credential`、`CredentialFile` 及 `service-commerce-mtls`），Commerce 通过 `nacos:///service-commerce` 注册，保留 `service-commerce-keyring`。

本次授权升级按 System → Commerce → Gateway 的顺序发布。配置中心保留两个服务一致的经营租户和现有上游地址，并清理旧商城开关字段。仍使用早期商城强制 mTLS 版本的环境需先成套完成内部 RPC 配置切换。

当前分级传输与鉴权策略已统一由 Nacos `BLADE_RPC` 分组装配：`dev` Profile 仅在回环与私有内网豁免 gRPC TLS（仍默认启用真实 Hydra 机器 JWT 鉴权），`test`/`prod` 强制全链路 gRPC TLS 与 `https://` 签发者校验，完整部署与回退步骤见 [内网 RPC OAuth2 与 TLS 部署](../rpc-oauth2.md)。

## 验证

回归覆盖全部商城路由的 RBAC、经营租户停用、权限撤销时的网关缓存、合并数据范围、完整兑换与重试，以及本人交付归属。数据库结构和角色授权迁移保持原有行为。

早期 B/C/D 批次文档与证据中的强制 mTLS 描述是当时实现记录；当前传输与鉴权方式以本文为准。

## 用户积分账户同步

用户资料由 System 提供，Commerce 使用已有 `blade_commerce_asset_account` 表保存积分状态。经营租户内现有用户和后续新增用户使用相同的同步路径。同步创建初始为 0 的账户，数据库唯一键保证重复同步只建一条。历史余额、积分流水及已有入账记录的归属继续有效。

上线按 System → Commerce → Gateway → Saber 的顺序。自动建账在 Commerce 配置 `AccountRoster` 并在 System 的 `RuntimeSettings.Callers` 中为 `service-commerce` 声明 `Namespaces: [commerce, commerce-roster]` 和经营租户 `TenantIDs`（服务调用身份统一由 Hydra 机器 JWT 承载，不再使用静态 `CredentialFile`）。配对示例见 `deploy/nacos/base/` 与 `deploy/nacos/overlays/{dev,prod}/` 的服务配置模板。同步启动后立即执行首轮，随后每隔 15 秒执行，故障恢复后补齐。此路径可在关闭 MQ 的环境中运行。

未启用 `AccountRoster` 同步时，运营列表按当前授权范围读取用户资料，并将暂缺积分记录的用户显示为 0 分待开户。手工发放仍可完成首次建账。同步启用后，列表可同时按已记账账户的归属快照与未记账用户的当前部门授权。

回退时先回退 Commerce 或关闭同步配置，再回退 System 的目录契约。已初始化的零积分账户与既有流水可由旧商城代码读取，数据库无需回退。
