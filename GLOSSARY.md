# go-blade 领域术语表 (Glossary)

本文档统一定义 `go-blade` 微服务底座工程中的核心领域概念，供开发者与 Agent 参考对齐。

---

## 1. 认证与安全 (Auth & JWT)
- **BladeUser / BladeClaims**：对齐 SpringBlade 的 JWT 载荷声明实体，包含 `tenant_id`、`user_id`、`dept_id`、`role_id`、`role_name`、`account`、`user_name` 等元数据。
- **Access Token**：短期访问凭证（默认有效 2 小时），类别标记为 `access_token`，用于携带用户上下文访问业务 API。
- **Refresh Token**：长期刷新凭证（默认有效 24 小时），类别标记为 `refresh_token`，仅用于在换发接口获取新的一组双 Token。
- **Token Blacklist (令牌黑名单吊销)**：基于令牌 SHA-256 摘要（`blade:jwt:blacklist:<sha256>`）存储于 Redis 与进程内内存的即时吊销机制，用于支撑主动登出（`/blade-auth/oauth/logout`）或强制下线场景下的令牌实时失效。
- **Ory Hydra**：独立的无头 (Headless) OAuth 2.1 与 OpenID Connect (OIDC) 授权服务器基础设施，仅负责协议流、客户端与非对称密钥管理。
- **客户端归属租户** 决定哪个租户可以管理客户端目录记录。
- **机器客户端获准租户** 是机器主体可执行业务动作的租户集合。平台可对一个机器客户端授予多个租户。
- **用户委托** 是获授权的调用服务在已确认的用户身份下执行业务动作，接收服务按实际用户复核该动作。
- **Login / Consent Challenge**：Hydra 登录与授权流程的核心挑战机制。Hydra 生成唯一 challenge 串重定向至业务服务，经业务校验并注入 `BladeClaims` 后回调 Hydra Admin API 完成换票。
- **JWKS (JSON Web Key Set)**：存储公钥集合的标准 JSON 格式端点（如 `/.well-known/jwks.json`），供网关和资源服务器动态拉取以校验 Access Token 签名。

## 2. 多租户与数据权限 (Multi-Tenancy & DataScope)
- **TenantID (租户标识)**：系统多租户隔离主键，顶级管理租户编号固定为 `"000000"`。
- **Blade-Tenant-Id**：网关及 HTTP 请求头中传递租户编号的标准键名。
- **TenantPlugin**：GORM 插件，自动对包含 `tenant_id` 字段的数据表执行单条/批量赋值及 CRUD 作用域过滤。
- **AuditPlugin (自动审计插件)**：GORM 插件，在 Create/Update 阶段自动从上下文 `BladeClaims` 提取身份，填充 `create_user`、`create_dept`、`update_user`、`create_time`、`update_time`、`status` 与 `is_deleted`。
- **DataScope (行级数据权限)**：对标 SpringBlade 的五级行级数据可见性规则（`1:全部数据`、`2:自定义部门`、`3:本级部门`、`4:本级及子部门`、`5:仅本人数据`），由 `DataScopePlugin` 在查询阶段自动追加 `dept_id` 或 `create_user` 过滤条件。

## 3. 分布式与精度 (Snowflake & ID)
- **NodeID (节点编号)**：雪花算法分布式机器节点编号（取值范围 0-1023），支持通过 `InitAutoNode` 基于 Redis 原子自增取模或主机进程指纹哈希动态分配，避免多副本扩容时的 ID 冲突。
- **snowflake.ID**：自定义 64 位整型类型，JSON 序列化为 string（如 `"1782390182301"`），避免前端 JS `Number.MAX_SAFE_INTEGER` 截断。

## 4. 传输协议、高可用治理与响应 (Response, RPC & Resilience)
- **Response[T] (统一响应)**：对标 SpringBlade `R<T>`，包含 `code`, `success`, `msg`, `data` 四大核心字段。
- **IPage[T] (分页结构)**：包含 `records`, `total`, `size`, `current`, `pages`，无缝对接 Saber 前端表格。
- **ResultCode / CodeError**：对标 SpringBlade 的统一业务错误码体系。
- **CircuitBreaker (熔断器)**：gRPC 客户端三态自适应熔断器（`Closed` / `Open` / `HalfOpen`），仅对系统级故障（如 `Unavailable`、`DeadlineExceeded`、`Internal`）计数熔断，对业务错误码豁免。
- **Singleflight (并发请求归并)**：`pkg/cache` 内置的防缓存击穿机制，当热点缓存 Key 失效时，同一进程内的高并发未命中请求仅执行一次底层回源加载并共享结果。

## 5. 可观测性、事件驱动与运维治理 (Observability, Event & Audit)
- **Health Probe (健康检查探针)**：`pkg/health` 提供的存活（`/healthz/live`）与就绪（`/healthz/ready`）HTTP 探针及 `grpc.health.v1.Health` 标准协议实现。
- **EventBus (异步领域事件总线)**：`pkg/event` 提供的并发 Worker 池事件发布/订阅组件，支持跨协程自动保持 `TenantID` 与 `TraceID` 上下文、优雅关机排空（Graceful Drain）及与 `pkg/mq` 的桥接适配。
- **MQ Broker (可插拔多驱动消息队列)**：`pkg/mq` 提供的统一消息队列契约，默认内置 `Redis Streams + Memory` 双模自适应驱动并支持 `Kafka` 等可插拔驱动；原生支持 `WithGroup` 集群竞争消费、`WithBroadcast` 全实例广播消费、`<topic>.dlq` 死信队列、`WithDelay` 延迟投递及 GORM 本地事务发件箱（`Transactional Outbox`）。
- **RiverRuntime (`pkg/job`)**：基于 `riverqueue/river`（MPL-2.0）+ `riverpgxv5` 与独立有界 `*pgxpool.Pool`（`database.OpenPGXPool`）封装的 PostgreSQL 原生分布式任务队列与周期调度门面，无需 Redis 即可实现多副本自动选主、Cron/固定间隔周期调度（`AddPeriodicCron` / `AddPeriodicInterval`）、防重入队、指数退避重试、`InsertInGormTx` GORM 同事务原子入队及 `StopAndCancel` 优雅停机；内置 `RiverObservabilityMiddleware`（OTel Root Span 与 5 项 `blade_job_*` 黄金指标）与严禁输出 `EncodedArgs` 的 `RiverErrorHandler`。
- **River Schema（多服务独立队列 Schema）**：按微服务隔离部署的 River 专属 PostgreSQL Schema（当前为 `river_auth`、`river_commerce`、`river_system`、`river_desk`），由部署期工具 `scripts/cmd/migrate` 统一迁移校验并由 `ValidateRiverSchema` 禁止使用 `public`、`information_schema` 或 `pg_*`，既避免跨服务 `river_leader` 选主竞争，又守住 `public` 零外键/零 `CHECK`/零触发器/零生成列架构红线。
- **RunLoop (`pkg/job.RunLoop`)**：面向存量高频业务状态机（商城充值入账/查单/退款、跨服务履约、VPN 订阅与流量切换）的轻量常驻轮询容器，提供单轮 `defer recover()` Panic 隔离、脱敏堆栈日志、`ctx.Done()` 优雅退出与 `blade_job_*` 指标上报；在 PostgreSQL 路径配合短事务 `FOR UPDATE SKIP LOCKED` 实现多副本并发安全认领。
- **OutboxCleaner (`pkg/mq`)**：事务发件箱（`blade_mq_outbox`）有界小批量留存清理与死信巡检组件，仅物理删除超过保留期（默认 7 天）的已成功投递（`status=1`）记录，绝不删除待投递（`status=0`）与失败死信（`status=2`），并将死信与超龄待投递数量上报 `blade_job_backlog_items` 指标与脱敏告警日志。
- **riverui（River 内网运维面板）**：River 官方独立 Web 运维界面，通过 `DATABASE_URL` 与显式 `RIVER_SCHEMA`（`river_auth` / `river_commerce` / `river_system` / `river_desk`）巡检或受控处置作业；**严禁暴露至公网或挂载对外 Gateway**，仅允许内网 / VPN / 堡垒机经前置运维认证与仅授权 `river_*` Schema 的最小权限数据库角色访问。
- **Distributed Scheduler (兼容内存调度器)**：`pkg/job.Scheduler` 提供的轻量周期/Cron（5/6 段及 `@daily`/`@every` 宏）内存调度兼容层（支持 `pkg/lock` 互斥与 `StopWithContext` 在途取消），现主要用于无 PostgreSQL 环境的单元测试与夹具；生产微服务周期任务统一运行于 `RiverRuntime`。
- **Outbound HTTP Client (`pkg/httpclient`)**：统一出站 HTTP 治理客户端，内置 OpenTelemetry `traceparent` 与 `Blade-Tenant-Id` 自动注入、Prometheus 指标采集、三态熔断器与指数退避重试。
- **Lifecycle Manager (`pkg/lifecycle`)**：多阶段优雅停机编排器，按 `PhaseTrafficDrain` -> `PhaseServerStop` -> `PhaseBackgroundWorker` -> `PhaseMessageQueue` -> `PhaseObservability` 顺序编排资源安全释放。
- **AuditLog (操作审计日志)**：`pkg/auditlog` 对标 `blade_log_api` 的写操作审计组件，内置 `MaskJSON` 对密码、密钥、Token 及手机号进行自动掩码脱敏，并支持通过 `MQRecorder` 异步投递至 `services/system` 持久化落库。
- **EncryptedString & MaskStruct (`pkg/crypto`)**：基于 `AES-256-GCM` 的 GORM 透明字段加解密类型、HMAC-SHA256 盲索引（`BlindIndex`）与基于结构体 `mask` 标签的响应脱敏工具。
- **SSE Hub (`pkg/sse`)**：多租户隔离的 Server-Sent Events 实时消息流中心，支撑通知公告等实时事件跨网关推送到前端。

## 6. 商城与积分兑换 (Commerce & Redemption)

**Commerce（商城）**：租户内经营商品、兑换与交付的业务域；本期经营模式为平台自营单店。

**Commerce Order（商城订单）**：记录买家取得商品时的成交条件及交付结果的业务凭证；积分兑换同样形成商城订单。
_Avoid_：把兑换记录与商城订单当作两个互不关联的概念。

**Points（积分）**：按整数分值计量、可用于兑换商品的额度，与任何货币金额没有默认换算关系。
_Avoid_：金币、人民币分、现金余额。

**Balance（余额）**：按明确货币单位计量的可用价值，与积分属于不同计量的资产；本期不启用。

**Asset Account（资产账户）**：某租户内某用户持有某种资产的账户；本期仅使用积分账户。

**Asset Ledger（资产账本）**：记录资产增减及其业务原因、主体和前后结果的不可变历史。
_Avoid_：把可删除的操作日志视为资产账本。

**Ledger Reversal（账本冲正）**：以反向变动更正原资产变动、同时保留原记录的行为，不等同于商品退款或撤销交付。

**充值档位**：运营预先设定的人民币售价和对应到账积分。

**充值订单**：买家购买积分时形成的凭证，记录成交档位、应收金额、应入积分及到账状态。

**支付单**：记录充值渠道、原收款商户、渠道交易标识和确认收款结果的凭证。

**原路退款**：将一笔充值实收全额经原支付渠道退回，并处理对应积分的业务操作。

**商户实例**：由经营租户持有、具有固定渠道商户身份的一组收款配置。

**Settlement（结算）**：订单消费资产或确认收款的事实，包含明确的方法与计量单位；本期为积分扣减。

**Fulfillment（履约）**：按商城订单约定，向买家提供卡密或资料访问权益的过程。

**Download Entitlement（下载权益）**：买家因成交取得的、针对特定资料版本的访问资格，与短期下载链接不同。

## 7. VPN 接入

**VPN（VPN 接入）**
为租户用户提供网络接入权益的业务域，涵盖套餐、用户订阅、开通续期、流量配额及资源池。

**VPN 套餐**
可复用的接入权益模板，定义流量配额和使用期限。发布版本记录某一时点的权益条款。

**VPN 面板**
承载和管理接入账户的运行实例。一块面板可以绑定多个 VPN 套餐。

**VPN 面板账户**
实际存在于某一面板的接入账户。同一租户用户最多绑定一个 VPN 面板账户，首次开通可复用已认领的存量账户。

**VPN 基础套餐周期**
一次发放或购买产生的固定期限接入权益，关联到用户的 VPN 面板账户。同一账户同一时间最多有一个生效的基础套餐周期，可提前购买多个依次接续的周期。

## 8. 契约驱动网关与统一 RPC 治理 (Proto Contract & Gateway)

- **Proto Contract（契约元模型与注解）**：定义在 `api/proto/blade/v1/contract.proto`（扩展号段 `50001–50003`）上的唯一声明式契约，覆盖 `ServiceOptions`（`logical_service`、`default_rpc_scope`、`default_rpc_identity`、`gateway_exposed`、`backend_auth_mode`、`default_http_profile`）、`MethodOptions`（`http`、`auth`、`rpc`，含单绑定 `HttpBinding` 覆写与 `optional_auth`）和 `FieldOptions`（`required`、`mask`、`write_only`、`server_injected`、`id_string`、`json_name_override`），由标准 `protoc` 编译进描述符且不引入任何外部 protoc 插件。
- **Contract Registry（契约注册表）**：`pkg/contract` 提供的零业务服务依赖、不可变只读契约视图（由 `contract.Load` / `contract.LoadStrict` 从 `protoreflect.FileDescriptor` 解析并执行 Fail-Closed 完整性校验），统一向网关运行时、代码生成器、策略编译器与 OpenAPI 生成器暴露 `Services()`、`Method()`、`HTTPRoutes()`（按 `EffectiveAuth()` 解析）、`PublicPaths()`、`OptionalAuthPaths()`、`CompileRPCPolicies()` 与 `GenerateOpenAPI()`。
- **Declarative Gateway Kernel（声明式网关内核）**：`pkg/gateway` 提供的深模块四段式 HTTP-to-gRPC 运行时管道（`Endpoint[Req, Resp]`：治理前置 -> 严格描述符解码 -> 强类型 RPC 调用 -> 响应编码与脱敏），配合 `scripts/gen-gateway.go` 生成极薄的强类型 `<domain>_contract_gen.go` 与 `Hooks`，直接调用 `v1.XxxClient` 并在兼容既有强类型 Client mock 单测的前提下消除手写 DTO 与路径前缀硬编码。
- **VO_ADAPTER（历史视图适配模式）**：`ResponseMode` 的一种受控兼容模式（由 `Endpoint.ToVO` 强类型钩子承载），专用于 `System`/`Auth` 等存量 SpringBlade 聚合接口或历史分页视图转换，在保留前端零破坏字段结构的同时复用统一治理、鉴权、脱敏与信封包装。
- **Escape Hatch / `custom_handler`（协议逃生舱）**：当接口涉及 SSE 实时流、文件上传/下载流、第三方支付原始报文验签、Cookie 会话或混合鉴权多路扇入等非标准 HTTP 协议时，在 `.proto` 中标注 `custom_handler: true`，通过 `pkg/gateway.WrapCustomHandler` / `CustomRestRoute` 由强类型 `Hooks` 承接协议解析，但仍受统一契约白名单、`no-store`、RBAC 权限、审计与 RPC 策略治理约束。
- **Backend Auth Mode（服务端分级鉴权模式）**：`pkg/rpc.NewContractAuthInterceptor` 依据 `.proto` 声明的 `backend_auth_mode` 执行的服务端契约复核策略；其中 **`REALTIME_RESOLVE`** 强制注入 `BusinessAuthorizer` 并实时调用 `System.ResolveBusinessAccess` 复核动作权限与注入行级 `DataScope`/`TargetDeptID`（适用于商城、支付、VPN 等高敏域），而 **`GATEWAY_DELEGATED`** 在受控 TLS 内网与允许调用方前提下信任网关实时核验后的委托身份元数据，由服务端继续守卫租户隔离与资源归属（适用于常规与自身托管鉴权的域）。
- **RPC Policy（内网 RPC 策略与静态加载）**：从 `.proto` 契约编译产出的内网机器鉴权规则（`deploy/rpc/policies.json`），对 `gateway_exposed: true` 服务生成 `/<pkg>.<Service>/*` 通配规则并将精确例外规则确定性前置排序，对非网关内部调用方严格生成逐方法精确白名单；各服务启动时经 `serviceboot.ConfigureRPC` / `config.LoadRPCSecurity` 静态加载（不做运行时策略热重载），变更时通过 `scripts/sync-rpc-policies.go -publish-nacos`（`casMd5` 乐观锁仅替换 `Policies`）同步后按依赖滚动重启；出站策略缺失统一收敛为 `codes.Unimplemented` 并由网关映射为 HTTP `503` 与 `blade_log_error`。
- **Outbox（事务发件箱）**：依托 `pkg/mq` 的本地事务消息表机制（`ExecuteInTx` / `PublishInTx` 写入 `blade_mq_outbox`，由内置独立 Panic 隔离的 `OutboxRelay` / `OutboxRelayRunner` 结合分布式锁异步补偿投递，并由 `OutboxCleaner` 有界清理超期 `status=1` 已发记录与巡检 `status=2` 死信及超龄待投递积压），确保跨服务异步通知与事件发布与本地业务数据库事务保持最终一致性。
