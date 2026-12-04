# Nacos 开发配置发布

本机 `dev-go` 使用 `127.0.0.1:18848`，gRPC 为 `19848`，控制台为 `http://127.0.0.1:18880/`。Nacos 在现有 WSL PostgreSQL 实例的 `blade_nacos` 库保存配置、历史和权限，业务服务连接 `blade_go`。专用 Nacos 编排使用镜像中的 PostgreSQL 方言及配套表结构。 [数据源配置](https://www.nacos.io/en/docs/v3.2/plugin/datasource-plugin/) · [Compose 定义](../docker-compose/nacos-postgresql-dev.yml)

本机服务从 [bootstrap-dev.yaml](bootstrap-dev.yaml) 读取环境地址。以服务 `system` 为例，应用加载 `blade-common.yaml` 和 `system-api.yaml`，注册 `service-system`，调用方使用 `nacos:///service-system`。共享引导中 `NamespaceID` 和 `Group` 可分别省略，默认值为 `public` 和 `DEFAULT_GROUP`。本机开发保留已发布的 `dev-go` DataID。

为服务进程注入 `NACOS_USERNAME`、`NACOS_PASSWORD`、`BLADE_DB_DSN`。Auth 和 Gateway 需共享 `JWT_ACCESS_SECRET`。按环境功能提供 `REDIS_PASS`、`AUTH_CLIENT_SECRET_KEY`、`BLADE_CSRF_SECRET`、`EMAIL_HMAC_SECRET`、`SMTP_USERNAME`、`SMTP_PASSWORD` 及报表凭据。Commerce 和 VPN 的密钥环通过配置中的部署文件引用加载。历史环境须继续使用原生效的密钥材料。

配置读取、监听及服务发现使用同一命名空间和分组。本机回环 Nacos 自动选用回环注册地址。Compose 使用容器 IP，Kubernetes 通过 Downward API 提供 Pod IP。其他环境的通配监听由部署提供 `NACOS_INSTANCE_IP`。

在仓库根目录依次发布缺失的共享和服务配置。发布命令会回读，遇到已有差异时退出，可在 Nacos 控制台审阅并发布调整。

```bash
go run ./scripts/publish-nacos.go -f deploy/nacos/bootstrap-dev.yaml -source deploy/nacos/dev-go/blade-common.yaml
go run ./scripts/publish-nacos.go -f deploy/nacos/bootstrap-dev.yaml -source deploy/nacos/dev-go/ai-api.yaml
cd services/ai
go run ./cmd/api
```

命令加上 `-check` 可只读核验远端配置。服务启动要求两个 DataID 都存在。配置格式错误、连接失败或服务名不匹配时，启动日志会提示核对对应引导或数据集。

AI 默认监听 HTTP `8892` 和 gRPC `9005`。启动后检查 `/healthz/ready`，并通过标准 `grpc.health.v1.Health` 检查 RPC。Gateway 实际发布的配置还应包含 `Upstreams.AI.Enabled: true`（参照 `dev-go/gateway-api.yaml`）；升级已有网关配置时仅合入该配置块，保留环境原有设置。

遇到 `empty config content received from nacos (dataId: ai-api.yaml, group: DEFAULT_GROUP)`，先检查上述远端配置是否存在。保留配置缺失时的启动失败，避免意外连接到本地默认数据库。

## 积分商城（本机开发）

商城的 GoLand 启动项为 `services/commerce`，使用本机引导文件。首次使用前执行全库版本化迁移（见部署指南），再从仓库根目录发布缺失的服务配置：

```powershell
go run ./scripts/publish-nacos.go -f deploy/nacos/bootstrap-dev.yaml -source deploy/nacos/dev-go/commerce-api.yaml
Set-Location services/commerce
go run ./cmd/api
```

`dev-go` 中 System 注册 `service-system`，在 gRPC 端口 `9002` 使用 TLS。Auth、Desk、AI、Gateway、Commerce 和 VPN 复用统一 RPC 客户端，按链路透传用户及租户身份。外部请求由 Gateway 验证 JWT。

当前 `dev-go` 从 `commerce-api.yaml` 读取 `CardActiveKeyVersion`、`CardKeys`、`CardHashKey`，从 `vpn-api.yaml` 读取 `PanelStore.KeyringJSON`。八个服务从 `BLADE_RPC` 分组读取共享 RPC 配置和各自的服务凭据。来源由公共配置 `blade-common.yaml` 的 `RPCSecurityGroup` 启用。迁移时保留历史密钥版本与调用双方相同的凭证。 [Nacos RPC 配置](../../docs/rpc-oauth2.md#通过-nacos-加载-rpc-凭据)

Commerce 复用 `blade-common.yaml` 中的 PostgreSQL 和 Redis 配置，HTTP `8893` 仅提供本机探针。依赖就绪后将 TLS gRPC `9006` 注册为 `service-commerce`。按 System → Auth / Desk / AI / Resource / Commerce / VPN → Gateway 顺序启动。Saber 继续通过网关访问商城。 [商城 RPC 说明](../../docs/database/commerce-rpc.md)

## PostgreSQL 业务库

为目标命名空间的 `blade-common.yaml` 合入以下配置。服务专属 DataID 的 `DB` 配置在合并时优先。VPN 同样加载共享数据库配置。

```yaml
DB:
  Driver: postgres
  TablePrefix: blade_
  EnableTenant: true
  EnableAudit: true
```

由运行 Secret 注入 `BLADE_DB_DSN`，使用服务自己的角色、目标数据库、相同的 Schema、UTC 会话时区，以及环境认可的 TLS 配置。服务启动时校验 Nacos 合并后的 PostgreSQL 连接。用于部署迁移的 `BLADE_MIGRATION_DSN` 由独立 Secret 提供。 [发布配置](../README.md#61-发布准备)

## 最小 Compose

最小 Compose 为 Nacos 建立独立实例，先发布公共配置和六个应用配置，再启动相应应用。Gateway 默认开启 Auth、System、Desk、Resource 和 AI。可按环境调整 `Upstreams.<服务>.Enabled`。这个最小入口和其中的示例签名密钥只面向本地开发，其 HTTP 端口缺省映射到回环地址。

要复用已有 Nacos，先发布对应配置并将 `deploy/nacos/bootstrap-compose.yaml` 替换为该环境引导，再按环境部署 Nacos 认证和应用凭据。Gateway 热更新白名单及限流阈值。目标 Nacos 更换或其他业务配置变更按 Compose 发布流程重建相关容器。
