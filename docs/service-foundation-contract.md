# 新业务服务接入契约

新建或改造 go-blade 业务微服务、增加对外路由或接入新的服务间调用时，按本文核对受影响的链路。工程细则以 [AGENTS.md](../AGENTS.md) 为准。各工单记录适用项和验收结果。

## 统一微服务底座

- 所有业务微服务必须接入现有 go-blade 底座，复用 `pkg/` 的配置、服务发现、RPC、鉴权、数据访问、迁移和可观测性能力。禁止为单个业务域搭建独立底座，或在服务内部复制、替换已有公共组件。
- 需要可复用的公共能力时，先核对 `pkg/` 的现有实现，在对应组件扩展并提供测试。业务逻辑和第三方适配放在所属服务的 `internal/`。
- 交付时核对入口复用 `pkg/config` 与 `pkg/serviceboot`，服务调用复用 `pkg/rpc` 和 `api/proto`，对外路由经过统一 Gateway。按下列各节验证新增或改动链路。

## 1. 模块与接口

- 新服务位于 `services/<domain>/` 并加入 `go.work`。`cmd/api` 负责启动装配，业务逻辑、模型和第三方适配放在该服务的 `internal/`。共享技术能力复用 `pkg/`，服务间访问通过版本化契约，数据由所属服务读写。
- **契约优先（单一事实源）**：先在 `api/proto/<domain>/v1/*.proto` 定义 RPC 消息与 `blade.v1` 自定义契约注解（HTTP 路由、访问级别、权限码、`json_naming`、`backend_auth_mode`、字段校验/脱敏/注入语义），再使用仓库锁定版本的 `protoc`（`.\scripts\gen_proto.ps1` 或 `./scripts/gen_proto.sh`，严禁引入外部 protoc 插件）生成 `.pb.go` 与 `_grpc.pb.go`。变更已有契约时保留调用方依赖的字段语义和编号。
- **声明式网关绑定与 OpenAPI 自动生成**：Gateway 路由、请求严格解码（`JSON_STRICT` / `JSON` / `QUERY` / `ID_LIST`）、`VO_ADAPTER` 兼容适配与响应脱敏统一由 `pkg/gateway` 声明式内核承载，并由 `go run ./scripts/gen-gateway.go -write` 生成强类型 `<domain>_contract_gen.go` 与 `Hooks` 绑定（直接调用 `v1.XxxClient` 保持与 mock 单测兼容）；OpenAPI 3.0.3 规范由 `go run ./scripts/gen-openapi.go -write` 自动编译产出 `api/openapi/openapi.yaml`。禁止手写 `openapi.yaml`、`http-contract.json` 或在 `routes.go` 中硬编码业务路径前缀判断；仅非标准协议（SSE、上传下载流、支付回调验签、Cookie 会话等）标注 `custom_handler: true` 走逃生舱，网关原生无 1:1 RPC 的特殊端点（如 `session/csrf`、`user/export`、`user/import`）仍经 `pkg/response` 与 `pkg/validator` 守卫（存量本地桥接见 `bridge.go`）。
- 契约验收覆盖 Proto 生成一致性（`check-proto`）、网关绑定（`gen-gateway -check`）、OpenAPI（`gen-openapi -check`）、RPC 策略（`sync-rpc-policies -check`）以及权限声明与实际行为。流式下载、回调等接口按其协议定义访问和响应规则。

[契约元模型](../api/proto/blade/v1/contract.proto) · [声明式网关内核](../pkg/gateway/endpoint.go) · [网关生成器](../scripts/gen-gateway.go) · [OpenAPI 生成器](../scripts/gen-openapi.go) · [网关 OpenAPI](../api/openapi/openapi.yaml) · [路由覆盖测试](../services/gateway/test/openapi_migration_test.go) · [ADR-0005](adr/0005-proto-contract-driven-gateway-and-rpc-policy.md)

## 2. 启动配置与发现

- 服务入口向 `pkg/config.LoadService` 声明逻辑服务名。引导文件声明 `Profile`（`dev` / `test` / `prod`，优先级为 `APP_ENV` > 文件 `Profile` > 缺省 `prod` Fail-Closed），`NamespaceID` 显式配置优先（未配置时默认取 `Profile`），`Group` 缺省为 `DEFAULT_GROUP`。远端按 `[可选 blade-common.yaml]` → `blade-common-{profile}.yaml`（必选） → `<服务名>-api-{profile}.yaml`（必选）顺序深度合并，最后注入部署凭据（服务 YAML 内 `Name` 保持 `<服务名>-api` 不变）。离线开发和测试可显式使用 `-config-mode local -f <文件>`。
- 在启动时校验监听地址、上游配置、必需依赖和启用的功能。Nacos 模式下用逻辑服务名推导 `service-<name>` 和 `nacos:///service-<name>`。按可选功能开关决定是否连接上游。离线配置可使用静态地址。Gateway 监听公共和服务专属配置集，热更新鉴权白名单和限流阈值。
- 注册使用实际监听端口和实例所在服务网络的地址。最小 Compose 从容器网络读取本实例 IP。Kubernetes 通过 Downward API 将 Pod IP 注入 `NACOS_INSTANCE_IP`。单机开发中，Nacos 节点均为回环地址时，通配监听注册到本机回环地址。其他环境使用通配监听时，由部署环境提供 `NACOS_INSTANCE_IP`。
- 凭据通过部署 Secret 或受保护文件注入。配置模板使用示例值或引用。日志、Trace、测试证据、启动错误和返回体按敏感字段脱敏。

[统一配置入口](../pkg/config/service.go) · [服务装配](../pkg/serviceboot/boot.go)

## 3. gRPC 治理与访问边界

- 用 `pkg/rpc.NewServer` 装配服务端，使用 `rpc.ClientConfig` 与 `DialWithConfig` 或 `DialUpstream` 创建客户端。在统一拦截器上透传 `BladeClaims`、租户、请求 ID 和 Trace，配置调用超时及所需熔断策略。业务函数显式接收 `context.Context`。
- 所有 Nacos 启动模式服务统一通过 `serviceboot.ConfigureRPC` → `config.LoadRPCSecurity` → `rpc.ConfigureNacosSecurity` 从 Nacos `BLADE_RPC` 分组单通道内存加载服务端 TLS、OAuth2 Client Credentials 与 `blade-rpc-security.json` 方法权限（不做运行时策略热重载，禁止使用旧 `BLADE_RPC_*` 文件挂载或 `blade-service-credential` 静态共享密钥），并挂载 `pkg/rpc.NewContractAuthInterceptor` 实施 Fail-Closed 契约校验。前置一次性工具 `scripts/rpc-bootstrap.go` 负责从 `deploy/rpc/policies.json` 幂等同步 Hydra 客户端与 Nacos `BLADE_RPC`；`dev` 仅对回环与私有内网豁免 TLS，`test`/`prod`/缺省态强制全链路 TLS 与 HTTPS。`.proto` 服务级或方法级声明 `backend_auth_mode`：**`REALTIME_RESOLVE`** 强制注入 `BusinessAuthorizer` 调用 `System.ResolveBusinessAccess` 实时复核动作权限并注入 `DataScope`/`TargetDeptID`；**`GATEWAY_DELEGATED`** 在受控内网与允许调用方前提下信任网关实时核验后的委托用户态，业务层继续守卫租户与资源归属。`deploy/rpc/policies.json` 由 `go run ./scripts/sync-rpc-policies.go -write` 从 `.proto` 确定性编译，修改 Nacos 策略后需按受影响清单滚动重启相关服务。 [内网 RPC 部署](rpc-oauth2.md) · [初始化工具](../scripts/rpc-bootstrap.go) · [策略同步工具](../scripts/sync-rpc-policies.go)
- 对非幂等 gRPC 操作（或 `.proto` 中 `rpc.retryable` 显式/默认 `false` 的写操作）使用 `rpc.WithoutRetry()` 关闭应用层自动重试。网关出站策略或凭据缺失返回 `codes.Unimplemented`，统一映射为对外 HTTP `503` 并记录 `blade_log_error`。需要重投的写入依赖稳定的幂等标识、持久结果和回读核实。第三方出站 HTTP 复用 `pkg/httpclient` 的超时及熔断，按读写配置重试。动态路径和可能带有凭据的 URL 在进入 Trace、指标或日志前脱敏。

[RPC 治理](../pkg/rpc/rpc.go) · [契约鉴权拦截器](../pkg/rpc/contract_auth.go) · [出站 HTTP](../pkg/httpclient/httpclient.go)

## 4. 用户鉴权、动作权限与数据范围

- Gateway 复用 Auth 和 `pkg/jwt` 的访问令牌校验、过期及吊销检查，经 System 核对当前账号身份和角色。受保护业务以验证后的 `BladeClaims` 确定租户和操作者，核对显式租户头与 Claims 一致。访问 `000000` 的业务请求同样校验身份与租户，跨租户管理走显式授权路径。
- 每条对外路由在 `.proto` 中通过 `auth.access` 声明 `PUBLIC`、`AUTHENTICATED` 或 `PERMISSION`（权限路由同时声明 `auth.permissions` 与 `auth.exact_permission`），并可按单绑定 `HttpBinding` 覆写（`access_override`、`permissions_override`、`permission_mode_override`、`exact_permission_override`、`tenant_mode_override`、`optional_auth`）。公开路径与 `optional_auth` 路径（未携令牌匿名放行、携带令牌严格验签）由 `ContractRuntime` 自动同步至 `middleware/auth.go` 并在动态配置热更新时保留；`DefaultBuiltinWhitelist` 仅保留 5 个基础设施探针/文档路径。Gateway、System 菜单和 Saber 按钮使用同一精确权限码。
- 服务端对敏感 RPC 核对动作权限、账号、租户及目标资源归属，适用时通过 `database.WithDataScope` 注入当前范围（`REALTIME_RESOLVE` 模式下由 `NewContractAuthInterceptor` 自动写入）。本人、自部门和平台管理走各自授权路径。权限服务异常时拒绝敏感操作。测试无令牌、越权、跨租户、非本人及直接调用 RPC 等路径。

[Gateway 鉴权](../services/gateway/internal/middleware/auth.go) · [契约运行时](../services/gateway/internal/handler/contract_runtime.go) · [RBAC 与 DataScope](rbac-hardening.md) · [权限路由测试](../services/gateway/internal/handler/authorization_test.go)

## 5. 持久化与迁移

- 使用 `database.InitGorm` 并装配所需的租户、审计和 DataScope 插件。按 AGENTS.md §3.5 分类新表、定义实体和基础字段。由服务端确定 ID、租户、创建与更新元数据，向前端输出的雪花 ID 使用字符串。默认业务读写落实租户、逻辑删除与所需 DataScope。对原生 SQL、无模型操作和自定义 JOIN 逐表显式校验这些条件。
- 用数据库约束兜底业务唯一性，按并发需要使用事务、CAS 或锁。同步更新实体并增加 PostgreSQL 版本迁移，以部署迁移执行 DDL。修正已经执行的迁移通过新版本提交。用真实 PostgreSQL 验证新装、现有版本升级和涉及的并发场景，记录发布顺序与恢复方式。

[持久化规则](../AGENTS.md) · [数据库初始化](../pkg/database/database.go) · [迁移实现](../pkg/migration/migration.go)

## 6. 可选组件与异步任务

- 按功能选用 `pkg/cache`、`pkg/ratelimit`、`pkg/lock`、`pkg/job`、`pkg/mq` 和 `pkg/oss`。为可选依赖定义关闭行为和故障表现，覆盖启用与关闭两条运行路径。内存缓存、队列和锁提供进程内保证，需要跨实例共享状态或互斥时选用经过验证的共享依赖。
- 跨服务履约在本地事务中记录业务结果和待执行任务，外部调用在提交后执行。复用数据库持久任务或经真实环境验证的持久 Broker 与 Transactional Outbox。消费者按业务标识去重，验证超时、重复投递、重启和失败补偿。

[基础能力配置与降级](optional-components.md) · [Transactional Outbox](../pkg/mq/outbox.go)

## 7. 运维与交付验收

- 复用 `pkg/serviceboot`、`pkg/health` 和 `pkg/lifecycle` 提供存活、就绪、标准 gRPC Health、指标和优雅停机。就绪检查反映当前服务的必需依赖。可选业务或外部面板异常时，相关功能返回明确的不可用状态，Gateway 的核心路由保持可用。
- 复用 `pkg/trace`、`pkg/metrics`、`pkg/auditlog` 和 `pkg/errorlog` 记录可关联的脱敏信号。指标标签使用稳定路由或动作名。订阅凭据和完整订阅链接仅交给获授权的使用方。按配置核对审计记录的实际持久化能力。
- 将新模块纳入适用的 Docker、部署配置和检查脚本。完成 `gofmt`、`go vet`、`go test`，并确保三项契约一致性门禁（`sync-rpc-policies.go -check`、`gen-gateway.go -check`、`gen-openapi.go -check`，已集成至 `scripts/check.ps1` 与 `scripts/check.sh`）与 `check-proto` 全部通过；新增或改动的核心路径提供测试。涉及前端时完成 Saber 类型检查和构建，涉及外部服务时分别记录模拟联调与真实环境验收证据。

[部署与发布](../deploy/README.md) · [统一检查脚本](../scripts/check.ps1) · [Proto 一致性检查](../scripts/check-proto.ps1)

## VPN 的实现与验收事项

| 当前底座 | VPN 需要完成的接入 |
| --- | --- |
| System 的 `ResolveBusinessAccess` 支持 Commerce 和 VPN 平台面板查看。 | 账户及订阅工单继续接入相应权限码和数据范围，验证租户运营与本人访问。[业务授权实现](../services/system/internal/server/business_access.go) |
| VPN、Commerce 通过受保护的 gRPC 调用 System，用户权限由 System 实时复核。 | Gateway 承载用户 RPC。Commerce 通过独立的履约 scope 访问 VPN 的主 gRPC 入口。开通、变更或结算验证动作权限、租户和目标归属。 |
| Kafka 驱动默认使用内存传输。 | 首期履约计划采用 PostgreSQL 持久任务。引入消息传输时，以真实跨进程投递与重启恢复结果验收。[Kafka 实现](../pkg/mq/kafka.go) |
