# ADR 0005: 契约驱动网关、统一 RPC 策略与分级服务端鉴权架构

- **状态**: 已采纳 (Accepted)
- **日期**: 2026-12-03
- **决策人**: 架构团队、go-blade 核心维护者

---

## 1. 背景与上下文 (Context)

在 `go-blade` 完成多业务域 Protobuf Service 与 8 个微服务进程落地后，单个对外接口的契约与治理语义长期分散在 **6 处互相脱节的文件**中：

1. `api/proto/<domain>/v1/*.proto`：仅定义 gRPC 方法与消息体，不包含 HTTP 路由、鉴权访问级别、脱敏规则或内网 RPC 调用策略。
2. `api/proto/<domain>/v1/*_permissions.go` 与 `http-contract.json`：局部业务域手写的 RPC 权限码与 HTTP 映射补丁。
3. `services/gateway/internal/handler/*.go`（41 个非测试文件、超过 12,000 行胶水代码）：手写 HTTP DTO、Query/JSON 解析、严格字段校验与路由装配；`routes.go` 中积累了大量按路径前缀判断治理策略的硬编码分支，`middleware/auth.go` 中混杂业务白名单路径。
4. `api/openapi/openapi.yaml` 与 `commerce-payment.json`：手工同步维护 OpenAPI 3.0.3 路径、Schema 与 `x-access`/`x-permissions`/`x-rpc` 扩展字段。
5. `deploy/rpc/policies.json` 与 Nacos `BLADE_RPC / blade-rpc-security.json`：手工枚举内网 RPC 方法清单，缺乏全量 Proto 覆盖门禁。
6. 各微服务服务端拦截器与方法体：逐方法重复编写权限校验与 `DataScope` 注入样板。

**真实暴露的故障**：新增 `CommercePaymentService` 的 `SaveCustomRechargePolicy` 与 `TestPaymentMerchant` 时，网关路由、OpenAPI、RBAC 菜单与服务端实现均已就绪，但 `deploy/rpc/policies.json` 与 Nacos `blade-rpc-security.json` 仍沿用旧版静态方法枚举，导致网关出站拦截器在本地 0ms 拒绝请求（`出站内网 RPC 未获授权`），并被统一错误处理包装成误导性的「`403` 无操作权限」且漏记 `blade_log_error`。

---

## 2. 方案选型对比 (Options Considered)

| 维度 | 方案 A：`blade.v1` Custom Options + `pkg/gateway` 运行时内核 + 薄 `gen-gateway`（采纳） | 方案 B：引入 Envoy / `grpc-gateway` 生态插件 | 方案 C：纯运行时动态反射代理 |
| --- | --- | --- | --- |
| 工具链复杂度 | 复用已锁定的 `protoc 36.0` + `protoc-gen-go v1.36.12` + `protoc-gen-go-grpc 1.6.2`，**零外部 protoc 插件、零新基础设施** | 需引入 `protoc-gen-grpc-gateway`、`protoc-gen-openapiv2` 或 Envoy 控制面 | 零插件，但丢失编译期类型约束 |
| 网关定制与兼容 | 深模块 `pkg/gateway` 原生承接 SpringBlade 统一信封、`JSON_STRICT`、`SNAKE_CASE`/`CAMEL_CASE`、`VO_ADAPTER` 与 `custom_handler` | 难以原生适配历史混合命名、多路由扇入混合鉴权与 SpringBlade 信封 | 无法复用强类型 `v1.XxxClient` mock 单测 |
| 既有测试兼容性 | 生成极薄 `<domain>_contract_gen.go` 直接调用 `v1.XxxClient.Method`，**100% 兼容既有强类型 Client mock 单测** | 需重写全部网关单元测试体系 | 无法在编译期捕获 `Hooks` 遗漏 |

---

## 3. 核心架构决策 (Decision)

### 3.1 单一契约元模型（`api/proto/blade/v1/contract.proto`）

在保留号段 `50001–50010` 内定义 3 个 Protobuf Custom Options 扩展（`50001` `ServiceOptions`、`50002` `MethodOptions`、`50003` `FieldOptions`），严禁引入外部 protoc 插件：

- **ServiceOptions (`blade.v1.service`)**：声明 `logical_service`、`default_rpc_scope`、`default_rpc_identity`、`gateway_exposed`、`backend_auth_mode`（`REALTIME_RESOLVE` / `GATEWAY_DELEGATED`）以及 `default_http_profile`（`json_naming`、`no_store`、`omit_audit_payload`、`max_body_bytes`、`tenant_mode`、`error_profile`）。
- **MethodOptions (`blade.v1.method`)**：声明 `http`（`HttpBinding` 与 `additional_bindings`，支持 `request_mode`、`response_mode`、`custom_handler`、`json_naming` 覆写、以及单绑定覆写字段 `access_override`、`permissions_override`、`permission_mode_override`、`exact_permission_override`、`tenant_mode_override`、`optional_auth`）、`auth`（`AuthPolicy`，含 `optional_auth` 与 `target_user_field`）与 `rpc`（`RpcPolicy`，含 `identity`、`callers`、`scope`、`retryable`、`timeout_ms`）。
- **FieldOptions (`blade.v1.field`)**：声明 `required`（在原始 JSON Token / Query 层校验键存在且非 `null`，兼容 `proto3` `bool`/`int32` 标量）、`mask`、`write_only`、`server_injected`、`id_string` 与 `json_name_override`。

### 3.2 Fail-Closed 契约注册表（`pkg/contract`）

`pkg/contract` 作为零业务服务依赖的深模块，提供 `Load` 与 `LoadStrict` 将 `protoreflect.FileDescriptor` 编译为只读 `*Registry`，并在加载期执行 Fail-Closed 不变式校验：

- 校验 `logical_service` 与 `default_rpc_scope` 格式、`access` 与权限码一致性（`PERMISSION` 必有权限码、`PUBLIC` 必为空，且 `optional_auth` 仅允许用于 `PUBLIC` 路由、`USER` RPC 身份不得绑定在 `PUBLIC` 路由）。
- 归一化路径参数后禁止重复 `HTTP Method + Path`；校验 `audit_object_field`、`audit_target_field` 与 `target_user_field` 真实存在于输入消息。
- `QUERY` 模式仅允许标量或 `repeated` 标量；响应消息禁止包含 `write_only` 或 `server_injected` 字段。
- 提供 `HTTPRoutes()`（按 `EffectiveAuth()` 解析主绑定与 `additional_bindings`）、`PublicPaths()`、`OptionalAuthPaths()`、`CompileRPCPolicies()` 与 `GenerateOpenAPI()`。

### 3.3 声明式网关内核与强类型代码生成（`pkg/gateway` + `scripts/gen-gateway.go`）

- **四段式 `Endpoint[Req, Resp]` 运行时管道**（位于 `pkg/gateway`）：
  1. **Governance（治理前置层）**：基于 `Route.EffectiveAuth()` 自动执行 `Cache-Control: no-store`、`omit_audit_payload`、`max_body_bytes`、`idempotent_mode`（`DEFAULT` / `BYPASS_REPLAY` / `HEADER_KEY`）、`ExactPermission` 精确权限开关、RBAC 校验与租户校验。公开路径自动由 `ContractRuntime` 注册，使 `middleware/auth.go` 的 `DefaultBuiltinWhitelist` 收敛为仅保留 5 个基础设施路径（`/ping`、`/metrics`、`/openapi.yaml`、`/healthz/live`、`/healthz/ready`），`OptionalAuthPaths()` 支持无令牌匿名放行、有令牌严格验签。
  2. **Strict Descriptor Decode（严格输入解码层）**：基于 `json_naming`（`SNAKE_CASE` 兼容商城/系统等域，`CAMEL_CASE` 原生兼容 VPN 等域）校验 `JSON_STRICT` 原始 Token，拒收未知字段、别名、重复键、`null`、尾随数据及 `server_injected` 字段；执行 `required` 与 `id_string` 校验，提取审计元数据，并执行强类型 `BeforeInvoke` 钩子。
  3. **Typed RPC Call（强类型调用层）**：空客户端守卫返回 `503`；默认 `15s` 超时（支持 `timeout_ms` 覆写）；非幂等方法自动附加 `rpc.WithoutRetry()`；按 `error_profile` 映射业务错误。
  4. **Response Encode & Mask（响应编码与脱敏层）**：`PROTO_JSON` 按 `json_naming` 与 `EmitDefaultValues: true` 输出并在响应前强制断言无 `write_only`/`server_injected` 泄露、按 `mask` 脱敏；历史聚合/非对称接口使用 `response_mode: VO_ADAPTER` 调用强类型 `ToVO` 与结构化脱敏；统一经 `response.ResultResponse` 包装为 SpringBlade 信封。
- **非标准协议逃生舱（`custom_handler`）**：SSE 实时流、文件上传下载流、支付回调原始报文验签、Cookie 会话与多路混合鉴权扇入等非标准协议接口标注 `custom_handler: true`，通过 `WrapCustomHandler` / `CustomRestRoute` 承接，强制保留统一白名单、`no-store`、RBAC 与审计契约。
- **薄代码生成（`scripts/gen-gateway.go`）**：为每个服务生成 `services/gateway/internal/handler/<domain>_contract_gen.go`，输出强类型 `Hooks` 结构体（缺失 `custom_handler` / `VO_ADAPTER` 钩子时在编译期或装配期立即失败）与 `register<Service>ContractRoutes`。

### 3.4 统一 RPC 策略编译、静态启动加载与服务端分级鉴权

1. **统一策略编译与通配收口（`scripts/sync-rpc-policies.go`）**：
   - `gateway_exposed: true` 服务默认编译为服务级通配规则 `/<pkg>.<Service>/*`（`callers: ["gateway"]`），仅当个别方法覆写 `rpc.identity` 或 `rpc.scope`（如 `NotifyPayment`、`GetTenant`）时，将精确例外规则**确定性排序在通配规则之前**。
   - 非网关内部横向调用方（`rpc.callers`）严格仅生成逐方法精确白名单，绝不生成通配符。
   - `deploy/rpc/policies.json` 成为唯一构建期策略产物（过渡期 `policies.legacy.json` 已在全部 11 个服务迁移完成后删除）。
2. **静态启动加载（零运行时策略热重载）与 Nacos CAS 同步**：
   - 服务端与网关统一在启动期通过 `pkg/serviceboot.ConfigureRPC` -> `pkg/config.LoadRPCSecurity` -> `pkg/rpc.ConfigureNacosSecurity` / `ConfigureMachineAuthentication` 静态读取 `blade-rpc-security.json`。**`pkg/rpc/` 严禁注册运行时 `ListenConfig` 策略热重载监听**，避免安全策略切换窗口发生节点脑裂或常驻监听复杂度。
   - 变更极少变动的内部策略时，使用 `go run ./scripts/sync-rpc-policies.go -publish-nacos -f <bootstrap.yaml> [-group BLADE_RPC] [-dry-run]`：复用统一 `pkg/nacosv3` 客户端通过 Nacos v3 Admin API（`v3/admin/cs/config`）携带 `casMd5` 乐观锁发布并执行 5 秒轮询回读确认；流式 JSON 替换逻辑**仅更新 `Policies` 字段**，逐字节保留 `CA`、`Issuer` 与 `Clients`，并输出受影响的目标与调用方服务清单以指导按依赖顺序滚动重启（`-dry-run` 自动屏蔽一切密钥与证书内容）。
3. **服务端分级契约拦截器（`pkg/rpc.NewContractAuthInterceptor`）**：
   - 除 `grpc.health.v1.Health` 外，未登记在 `ContractAuthOptions.Services` 或 `Contract.Registry` 中的方法均 **Fail-Closed** 拒绝（`codes.PermissionDenied`、`unregistered_method`）。
   - 统一强制校验 `MACHINE` / `USER` / `EITHER` 入站身份与 `FixedTenant` 租户一致性。
   - **`REALTIME_RESOLVE`**（用于 `CommercePaymentService`、`CommerceService`、`VPNService` 等高敏或需行级 `DataScope` 的域）：装配期强制要求注入 `BusinessAuthorizer`（缺失则启动失败），运行时提取 `target_user_field` 调用 `System.ResolveBusinessAccess` 实时复核动作权限并将 `DataScope` 与 `TargetDeptID`（经 `TargetDeptFromContext` 读取）注入上下文。
   - **`GATEWAY_DELEGATED`**（用于 `SystemService`、`AuthService`、`DeskService`、`ReportService`、`AIService`、`ResourceService`、`SettingsService`、`FulfillmentService`）：在受控 TLS 内网与允许调用方白名单前提下信任网关实时校验后的委托身份元数据，避免普通请求重复回打 `System`（并防止 `SystemService` 自调用死循环），业务服务继续守卫租户与资源归属。
4. **出站策略缺失错误边界（HTTP `503` + `blade_log_error`）**：
   - 网关出站拦截器 `machineSecurity.outgoing` 发现本地缺失出站策略或客户端凭据时，代表部署/配置故障而非终端用户权限不足，必须返回 `status.Error(codes.Unimplemented, "出站内网 RPC 未获授权")`（不触发重试与 `CircuitBreaker`，且避免与业务 `codes.FailedPrecondition` 碰撞）。
   - `machineSecurity.outgoing` 拦截器在拒绝时输出含 `direction`/`rpc_method`/`target`/`rpc_caller`/`reason` 的脱敏 `Errorw` 日志（`pkg/rpc/machine_auth.go`）；`pkg/gateway.Endpoint`（及自定义回调辅助分支）通过 `rpc.IsOutboundPolicyError` 识别该错误后调用 `response.ReportServerError` 写入 `blade_log_error` 并交由 `response.ResultResponse` 输出 `xerr.ServiceUnavailable`；`pkg/response.ResultResponse` 本身不依赖 `pkg/rpc`，而是直接匹配 `codes.Unimplemented` 与 `"出站内网 RPC 未获授权"`，调用 `notifyServerError` 写入 `blade_log_error`、记录 `Errorf` 日志并以统一信封业务码 `503`（`xerr.ServiceUnavailable`）对外返回。

### 3.5 OpenAPI 3.0.3 自动生成与全仓 CI 门禁

- `scripts/gen-openapi.go` 由 `pkg/contract.Registry` 与内置网关原生基线（9 条无 1:1 RPC 的网关原生与探针路由）确定性生成 `api/openapi/openapi.yaml`（`3.0.3`）。
- `scripts/check.ps1` 与 `scripts/check.sh` 在 `gofmt`、生成器脚本 `go vet`/`go test` 与 Protobuf 桩检查之后，无条件执行 `sync-rpc-policies.go -check`、`gen-gateway.go -check` 与 `gen-openapi.go -check`，任何漂移或手改立即非零阻断。

---

## 4. 架构影响与后果 (Consequences)

### 正向影响
- **单一事实源与声明式收敛**：全部 **12 个 Protobuf Service（273 个 RPC）**均由 `api/proto/registry.go` 导出 `AllProtoFiles()` 统一纳管；其中 **187 个 RPC** 已收敛为声明式 `pkg/gateway.Endpoint` 绑定，仅保留 **86 处**真正非标准协议/格式/聚合逃生舱（`custom_handler: true`），网关内非 `bridge.go` 手写桥接调用已由 100+ 处收敛至 **57 处**。彻底清除了 `policies.legacy.json`、`api/openapi/legacy.yaml`、`http-contract.json`、`commerce-payment.json`、`payment_permissions.go`、`middleware/auth.go` 业务白名单硬编码及 `routes.go` 路径前缀硬编码；`deploy/rpc/policies.json` 收敛为 **27 条规则**。
- **故障根因消除**：新增 `gateway_exposed` 接口自动命中服务级通配规则，出站策略异常收敛为 `503` + `blade_log_error`，不再发生隐性 `403` 误报。
- **开发效率与 CI 防漂移**：新增标准 RPC 只需修改 `.proto` 并执行三条 `-write` 命令；CI 在 `gofmt` 后立即以 `-check` 门禁阻断手工篡改或漏生成。

### 权衡与约束
- **策略变更需滚动重启**：由于取消运行时策略热重载，修改稀少的 `Policies` 例外规则或新增内部跨服务调用方时，需执行 `sync-rpc-policies.go -publish-nacos` 并按输出服务清单滚动重启。
- **逃生舱纪律**：使用 `custom_handler: true` 或 `VO_ADAPTER` 仅限非标准传输协议与历史聚合兼容接口，新接口默认必须使用声明式 `PROTO_JSON` 与 `JSON_STRICT`/`QUERY`。

---

## 5. 运维手册与关联文档 (Runbook & References)

### 标准变更流程
1. 修改 `api/proto/<domain>/v1/*.proto` 契约注解并执行 `.\scripts\gen_proto.ps1`（或 `./scripts/gen_proto.sh`）。
2. 重新生成并提交产物：
   ```powershell
   go run ./scripts/sync-rpc-policies.go -write
   go run ./scripts/gen-gateway.go -write
   go run ./scripts/gen-openapi.go -write
   ```
3. 若涉及 `deploy/rpc/policies.json` 实质变化，同步 Nacos 并按回执清单滚动重启受影响服务：
   ```powershell
   go run ./scripts/sync-rpc-policies.go -publish-nacos -f deploy/nacos/bootstrap-dev.yaml -group BLADE_RPC -dry-run
   go run ./scripts/sync-rpc-policies.go -publish-nacos -f deploy/nacos/bootstrap-dev.yaml -group BLADE_RPC
   ```
4. 执行 `.\scripts\check-proto.ps1` 与 `.\scripts\check.ps1`（Linux/CI 执行 `./scripts/check-proto.sh` 与 `./scripts/check.sh`）验证全仓通过。

### 关联文档与源码
- [领域术语表](../../GLOSSARY.md) · [新业务服务接入契约](../service-foundation-contract.md) · [内网 RPC 的 TLS 与 OAuth2 部署](../rpc-oauth2.md) · [工程规范](../../AGENTS.md)
- [契约元模型](../../api/proto/blade/v1/contract.proto) · [契约注册表](../../pkg/contract/contract.go) · [声明式网关内核](../../pkg/gateway/endpoint.go) · [服务端契约拦截器](../../pkg/rpc/contract_auth.go)
- [策略同步工具](../../scripts/sync-rpc-policies.go) · [网关生成器](../../scripts/gen-gateway.go) · [OpenAPI 生成器](../../scripts/gen-openapi.go)
