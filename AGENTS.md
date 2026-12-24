# AGENTS.md - go-blade 工程规范与 Agent 协作指南

本文档定义 `go-blade` 微服务底座工程的架构演进阶段、代码规范与 Agent 协作准则。Agent 在此工程中执行设计、编码、测试与重构时，必须遵守本规范。

---

## 1. 工程现状与演进基线 (Current vs Target)

### 1.1 当前就绪基线 (Current Phase)
- **全局公共底座 (`pkg/`)**：已就绪独立模块 (`github.com/go-blade/pkg`)，包含统一结构化运行日志内核 (`pkg/logger`，基于 Go 标准库 `log/slog`、UTC RFC3339Nano 单行 JSON、四级语义、上下文自动注入与四路出口统一接管)、统一响应 (`pkg/response`)、统一错误码 (`pkg/xerr`)、JWT 鉴权、公共 OAuth2 机器令牌源 (`pkg/jwt.MachineTokenSource`)、RBAC 权限原语 (`pkg/jwt`) 与令牌黑名单吊销、分布式动态雪花 ID (`pkg/snowflake`)、多租户 GORM 隔离插件 (`pkg/tenant`，含 `ErrCrossTenantWrite` 异租户写入拦截)、数据库连接池与 `BaseEntity`/`TenantEntity`/分页助手/修复后自动审计 (`AuditPlugin`)/DataScope 行级数据权限/OpenTelemetry Tracing 插件/结构化慢查询 `GormLogger`/独立有界 PGX 连接池 (`OpenPGXPool`) (`pkg/database`)、零依赖版本化增量 SQL 迁移器 (`pkg/migration`)、图形验证码 (`pkg/captcha`)、gRPC 拦截器（含基于契约注册表的声明式分级鉴权拦截器 `pkg/rpc/contract_auth.go`、通用 `NewBusinessAuthorizer`、零 `testing` 依赖隔离的 `pkg/rpc/rpctest` 与 Nacos `BLADE_RPC` 单通道分级 TLS/机器鉴权装配）与负载均衡/熔断/重试治理 (`pkg/rpc`, `pkg/breaker`)、统一服务启动装配 (`pkg/serviceboot`)、跨服务履约契约底座 (`pkg/fulfillment`)、运行时受管设置客户端 (`pkg/settings`)、契约元模型解析与强校验注册表 (`pkg/contract`)、声明式四段式网关运行时内核 (`pkg/gateway`)、HTTP 客户端/服务端通用工具 (`pkg/httpclient`, `pkg/httputil`, `pkg/logpipeline`)、统一 Nacos v3 HTTP 客户端 (`pkg/nacosv3`)、Nacos 服务发现与支持 `BaseServiceConfig`/`RPCServiceConfig` 与 Profile 三层分层合并/云原生环境变量覆盖/热更新监听的配置中心 (`pkg/discovery`, `pkg/config`)、全链路追踪与防高基数指标监控 (`pkg/trace`, `pkg/metrics`，含 5 项 `blade_job_*` 后台任务黄金指标与 `blade_logpipeline_events_total` 独立管线指标)、标准健康检查探针 (`pkg/health`)、统一生命周期与优雅停机编排 (`pkg/lifecycle`)、泛型防击穿缓存 (`pkg/cache`)、结构化参数校验 (`pkg/validator`)、分布式互斥锁 (`pkg/lock`)、支持运行时热更新的双模限流器 (`pkg/ratelimit`)、多租户对象存储 (`pkg/oss`)、可插拔多驱动分布式消息队列与事务发件箱/发件箱留存清理与死信巡检 (`pkg/mq`，内置 Redis Streams + Memory 双模、支持 `RegisterDriver` 扩展及 `OutboxCleaner`)、基于 PostgreSQL 原生 River 的分布式任务队列与周期调度底座 (`pkg/job`，含 `RiverRuntime`、4 服务独立 Schema、`InsertInGormTx`、`RunLoop` Panic 隔离、River `slog` 接入与兼容内存 `Scheduler`)、字段级加解密与标签脱敏 (`pkg/crypto`)、多租户 SSE 实时流推送 (`pkg/sse`)、敏感字段与 Query 脱敏操作审计日志 (`pkg/auditlog`)、支持 `WithSensitiveKeys` 与按 rune 截断堆栈的全局系统异常日志采集底座 (`pkg/errorlog`) 及泛型表格导入导出底座 (`pkg/excel`)。
- **契约中心 (`api/`)**：已就绪独立模块 (`github.com/go-blade/api`)，包含统一契约元模型 `api/proto/blade/v1/contract.proto`、全部 **12 个业务域 Protobuf Service（273 个 RPC，其中 86 处 `custom_handler: true` 逃生舱、187 处声明式收敛）**（`ai`、`auth`、`commerce`、`commerce_payment`、`commerce_promo`、`desk`、`fulfillment`、`report`、`resource`、`settings`、`system`、`vpn`）生成代码、跨服务异步领域事件载荷契约 `api/events`，以及由契约自动生成的 `api/openapi/openapi.yaml` 统一网关 OpenAPI 3.0.3 规范契约。
- **核心微服务 (`services/`)**：已落地 `services/gateway`（统一 HTTP/gRPC 网关）、`services/auth`（认证中心）、`services/system`（系统管理、RBAC/DataScope 与受管设置服务）、`services/desk`（协同工作台与报表服务）、`services/resource`（资源与附件管理服务）、`services/ai`（AI 能力服务）、`services/commerce`（商城与支付服务）与 `services/vpn`（VPN 与履约服务）。
- **根目录工作区 (`go.work`)**：当前已统一纳入 `./api`、`./pkg`、`./scripts`、`./services/ai`、`./services/auth`、`./services/commerce`、`./services/desk`、`./services/gateway`、`./services/resource`、`./services/system`、`./services/vpn` **11 大模块**。
- **本地检查与工具链模块 (`scripts/`)**：已独立成模块 `github.com/go-blade/scripts`，包含迁出的全库 PostgreSQL 迁移 CLI (`scripts/cmd/migrate`，默认同步迁移并校验 `000001`–`000030`、`public` 架构红线与 4 个独立 River Schema，支持 `-skip-river` 隔离测试) 及 `scripts/check.ps1` / `scripts/check.sh`，统一对 `scripts` 与全部 10 个核心模块执行 `gofmt`、`go vet`、`go test`、Protobuf 桩校验、三项契约门禁（`sync-rpc-policies.go -check`、`gen-gateway.go -check`、`gen-openapi.go -check`）以及 AST 日志规范防回流静态门禁（`check-logging.go`）。

### 1.2 目标演进架构 (Target Architecture)
- **契约优先 (API-First)**：在 `api/proto/<domain>/v1` (Protobuf/gRPC) 与 `api/openapi/` 下持续演进接口契约，通过自动化工具生成传输代码。
- **微服务集合 (`services/`)**：在已落地的 8 个业务微服务（`gateway`、`auth`、`system`、`desk`、`resource`、`ai`、`commerce`、`vpn`）基础上，持续演进业务域能力。服务间交互严格通过契约 RPC 与单轨 Hydra 机器 JWT，服务内部模型与持久化强制收敛于 `internal/`。

---

## 2. 目录规范与职责边界

新增或改造业务微服务、对外路由或服务间调用时，按 [新业务服务接入契约](docs/service-foundation-contract.md) 接入统一微服务底座并验收。

参考社区流行的工程组织范式 (Standard Go Project Layout) 与 go-zero 最佳实践：

| 目录路径 | 职责边界 | 规范与约束 |
| :--- | :--- | :--- |
| `pkg/` | 全局基础通用底座公共库 | 纯通用技术库，严禁包含特定业务服务的业务模型或私有逻辑 |
| `scripts/` | 构建、静态检查与代码生成脚本 | 跨平台统一命令入口 |
| `deploy/` | 本地与线上编排部署清单 | `docker-compose/` 用于中间件联调，`k8s/` 用于生产部署 |
| `api/` *(演进中)* | 接口契约中心 | Protocol Buffers (gRPC) 契约与 OpenAPI 规范 |
| `services/<service>/` *(演进中)* | 微服务业务工程 | 业务逻辑强制收敛于 `internal/`，`cmd/` 保持薄层入口 |

---

## 3. 核心底座组件与编码约定

在开发任何底层或业务逻辑时，必须复用 `pkg/` 底座，禁止另起炉灶：

### 3.1 统一响应与异常收敛 (`pkg/response`, `pkg/xerr`)
- **HTTP 响应格式**：所有接口返回值必须符合 `pkg/response.Response[T]` 与 `pkg/response.IPage[T]` 分页结构。
- **异常收敛**：Handler 层统一使用 `pkg/response.ResultResponse(ctx, w, resp, err)` 处理返回。
- **安全防护**：未捕获的内部系统异常由 `ResultResponse` 在服务端打点追踪日志，向客户端仅输出模糊化安全提示，禁止将原始堆栈或 `err.Error()` 直出前端。
- **业务错误码**：在 `pkg/xerr` 中声明，抛出业务异常必须使用 `xerr.NewCodeError(code, msg)`。

### 3.2 整数精度与分布式动态雪花算法 ID (`pkg/snowflake`)
- **防精度截断**：凡需向前端 JavaScript 交互的 int64 雪花 ID，实体字段必须使用 `pkg/snowflake.ID`。
- **序列化规范**：`snowflake.ID` 自动在 JSON 序列化为 string（如 `"1782390182301"`），反序列化兼容 string 与 number。
- **动态节点分配**：支持通过 `snowflake.InitAutoNode(ctx, serviceName)` 或 `snowflake.AllocateNodeID(ctx, serviceName)` 动态分配 0~1023 节点编号（优先基于 Redis `INCR` 原子取模分配，Redis 不可用时自动降级为本机 Hostname + IP + PID + 服务名的 FNV-1a 哈希取模），消除多副本硬编码 `NodeID` 碰撞隐患。

### 3.3 多租户隔离 (`pkg/tenant`)
- **请求头规范**：网关及上游 HTTP 请求头传递 `Blade-Tenant-Id`（缺省默认为 `"000000"`）。
- **上下文字段**：使用 `pkg/tenant.FromTenant(ctx)` 与 `pkg/tenant.WithTenant(ctx, tenantID)` 读写租户。
- **GORM 插件机制**：`TenantPlugin` 根据 GORM 模型 Schema 注入租户条件或补齐插入租户，支持单条与批量切片模型插入，并显式拒绝与上下文不一致的跨租户写入（`ErrCrossTenantWrite`，经 `WithCrossTenant` 授权除外）；`blade_tenant` 等全局/技术表按显式名单豁免。原生 SQL、无模型操作及自定义 JOIN 必须自行核对隔离条件，写入租户一致性要求见 §3.5。

### 3.4 登录态、JWKS 双模鉴权与 Token 黑名单吊销 (`pkg/jwt`)
- **Claims 载荷**：使用 `pkg/jwt.BladeClaims` 对齐 SpringBlade 字段（`tenant_id`, `user_id`, `dept_id`, `role_id`, `role_name`, `account`, `user_name`）。
- **命名规范**：遵循 Go 惯用规范，缩写保持全大写（`TenantID`、`UserID`、`DeptID`、`RoleID`）。
- **双 Token 与类型隔离**：支持 `access_token` 与 `refresh_token`；`ParseToken` 强制校验令牌类型为访问令牌，刷新令牌通过 `RefreshTokenCtx` 基于 Redis Lua 脚本实现单次消费轮换防重放。
- **Token 黑名单主动吊销**：提供 `jwt.RevokeToken`、`jwt.RevokeTokenWithClaims` 与 `jwt.IsTokenRevoked`（以令牌 SHA-256 摘要作为键，支持 Redis + 进程内内存双模兜底）；`ParseTokenCtx` 与 `CompositeValidator` 自动拦截已吊销令牌并返回 `ErrTokenRevoked`，网关与认证服务在 `/blade-auth/oauth/logout` 登出时实时吊销令牌。
- **公共机器令牌源 (`pkg/jwt.MachineTokenSource`)**：导出解耦于 gRPC 与内网私有 CA 的 OAuth2 `client_credentials` 令牌源，内置按 `audience + scopes` 组合缓存、Singleflight 并发归并、本地 JWKS 验签与提前续期，供 `pkg/rpc` 及未来通用出站 HTTP 客户端统一复用。

### 3.5 数据库与持久化契约 (`pkg/database`)

本节约束新增表及本次修改涉及的持久化逻辑。存量结构逐步迁移；尚未实现的公共能力必须明确记录，不得将目标规范描述为已具备的框架保障。

#### 3.5.1 表分类与基础字段

设计表结构前，必须明确其属于租户业务表、全局业务表、关系表、日志/快照表或技术状态表。普通业务表统一包含以下字段：

| 字段 | PostgreSQL 类型 | 约束 |
| --- | --- | --- |
| `id` | `BIGINT` | 主键，应用侧雪花算法生成，不使用自增 |
| `create_user` | `BIGINT` | `NOT NULL DEFAULT 0`，创建人 |
| `create_dept` | `BIGINT` | `NOT NULL DEFAULT 0`，创建部门 |
| `create_time` | `TIMESTAMP(3) WITHOUT TIME ZONE` | `NOT NULL`，创建时间 |
| `update_user` | `BIGINT` | `NOT NULL DEFAULT 0`，最近修改人 |
| `update_time` | `TIMESTAMP(3) WITHOUT TIME ZONE` | `NOT NULL`，最近修改时间 |
| `status` | `SMALLINT` | `NOT NULL`，值域及默认值由业务定义 |
| `is_deleted` | `SMALLINT` | `NOT NULL DEFAULT 0`，0正常、1已删除 |

租户业务表增加 `tenant_id VARCHAR(12) NOT NULL`；全局业务表明确其全局属性。关系表、追加日志、不可变快照、短效凭证及技术状态表，按实际生命周期定义字段、唯一性和清理规则；采用精简字段集时，在设计中说明依据。行政区划等稳定参考数据可以使用自然主键。存量列的精度和非空约束按兼容迁移方案逐步收敛。

#### 3.5.2 实体复用与字段归属

- 通用基础实体及持久化行为统一收敛到 `pkg/database`；服务业务模型保留在各自 `internal/` 中。
- `BaseEntity` / `TenantEntity` 已在 `pkg/database/base.go` 落地，业务写模型优先通过结构体嵌入复用；尚未结构嵌入的既有模型须显式保证等效字段与行为。
- 同表只读投影可以仅声明所需字段；参与创建或修改的模型必须满足对应写入契约。
- 雪花主键及需向前端返回的雪花关联 ID 使用 `snowflake.ID`。
- `create_dept` 表示创建时部门；业务归属部门、所有者及 DataScope 过滤列必须分别明确。
- `sort`、`remark`、`lock_version`、`delete_user` 等按业务需要增加，不属于所有表的强制基础字段。

#### 3.5.3 创建与更新规则

- 主键、租户归属及创建元数据由服务端确定。普通业务更新不得修改 `id`、`tenant_id`、`create_user`、`create_dept`、`create_time`。
- 每次实际业务修改必须刷新 `update_user`、`update_time`；加载实体后 `Save` 不得保留旧操作者作为本次修改人。
- 系统任务、匿名流程和历史导入必须明确主体规则；0 表示已约定的系统或无身份主体，不得伪造管理员归属。
- `status` 使用业务枚举及明确默认值；公共插件不得将合法零值统一改写为1。
- 并发控制按业务要求采用事务、唯一约束、CAS 或锁。安全修订号、草稿修订号和并发版本号保持各自语义。

#### 3.5.4 租户与逻辑删除

- 普通租户业务写入以经过身份校验的上下文确定归属，拒绝实体租户与授权上下文不一致的写入。
- 租户业务读写必须同时满足租户、逻辑删除及适用的 DataScope 条件；全局操作和跨租户管理使用明确授权路径。
- 使用 `Raw`、`Exec`、无模型 `Table` 操作或自定义 JOIN 时，必须显式核对各表的隔离条件，并提供相应测试。不得仅凭数据库插件已注册就认定这些路径受到保护。
- 普通业务删除采用逻辑删除；默认详情、列表、统计和更新排除已删除记录。公共软删除能力落地前，由访问路径显式保证。
- 物理清理、凭证单次消费、不可变快照及外部系统同步删除，按各自生命周期使用专门路径，明确权限与事务边界。

#### 3.5.5 数据库约束与索引

- **禁止项（硬性红线）**：
  - **严禁**在数据库中设置外键（`FOREIGN KEY` / `REFERENCES`）及仅为外键服务的冗余复合唯一键（如 `UNIQUE (tenant_id, id)`）；实体关联完整性统一在应用层事务中校验父对象存在性、租户归属及逻辑删除状态，跨服务数据完整性通过服务契约维护。
  - **严禁**在数据库中设置业务 `CHECK` 约束（包括枚举集合、格式校验、跨列状态机与数值业务规则）；业务规则与状态机流转统一收敛在应用层领域服务。
  - **严禁**在数据库中设置触发器（`TRIGGER`）、存储过程或自定义函数承担业务逻辑或时间戳维护；审计元数据与 `update_time` 刷新统一由应用层持久化逻辑保障。
  - **严禁**新增 `GENERATED ALWAYS AS (...) STORED` 等业务衍生生成列；条件唯一场景统一使用 PostgreSQL 原生部分唯一索引（`CREATE UNIQUE INDEX ... WHERE ...`）。
- **数据库职责边界**：数据库仅承担主键（`PRIMARY KEY`）、基础数据类型 / `NOT NULL` / `DEFAULT`、查询索引，以及防并发重入/防重复/防双花必需的业务唯一索引；应用层查重用于提供友好提示。
- 新表使用 PostgreSQL、`blade_` 前缀和小写下划线。明确文本排序规则、业务键大小写及时间字段语义。
- 文档、ER 图和新表 DDL 的字段顺序保持一致：`id → 核心业务字段 → tenant_id → 基础元数据`。
- 租户内唯一键包含 `tenant_id`；关系表按业务关系建立复合唯一约束。
- 必须明确逻辑删除后业务键能否复用。永久占用编码与仅有效记录唯一采用各自对应方案，不统一套用包含 `is_deleted` 的唯一键。
- 索引根据实际过滤、关联和排序设计，不机械为所有基础字段增加单列索引。
- 存量历史迁移文件保持原样不改；全库历史遗留外键、业务 `CHECK`、触发器及衍生列已通过 `000023_drop_foreign_keys_checks_triggers_and_generated_cols.up.sql` 统一清理（等价转为 PostgreSQL 原生部分唯一索引），并由 `services/commerce/internal/schema/postgres.go` 的 `VerifyPostgreSQLArchitectureRedlines` 作为反向红线门禁防止回流。

#### 3.5.6 结构变更与验收

- 数据库变更必须记录字段、NULL、默认值、枚举、约束、索引、历史回填、发布顺序及失败恢复方案。
- 同步维护实体和 `deploy/sql/postgresql/migrations/` 中的新增迁移。验证空库初始化与存量升级得到一致结构。
- 已执行迁移保持原文件及校验和，修正通过新增版本完成。
- 业务请求处理期间不得执行 `AutoMigrate` 或其他 DDL；结构变更通过部署迁移执行。
- 收紧非空或唯一约束前，必须检查历史 NULL、重复数据和旧版本写入兼容性；不得自动猜测数据归属。
- 修改持久化行为须覆盖实际使用的创建、更新、隔离、逻辑删除及并发场景。
- 在真实 PostgreSQL 上验收 DDL、空库初始化和升级路径。

#### 3.5.7 现有底座与收口边界

- 连接通过 `database.InitGorm(cfg)` 初始化，按配置挂载租户、审计元数据和 DataScope 插件，日志使用接入 `pkg/logger` 的结构化 `GormLogger`（`Warn` 与慢查询使用真 `WARN` 级别，通过 `CallerSkip` 指向业务调用点并完整保留 `WithSensitiveSQL` 脱敏边界）。后台 River 运行时通过 `database.OpenPGXPool(ctx, cfg, opts...)` 建立与业务 GORM 连接池物理隔离的有界 `*pgxpool.Pool`（默认 `MaxConns=8`、`MinConns=1`），避免后台任务挤占在线 API 连接。
- `AuditPlugin`、`TenantPlugin` 与迁移架构红线已完成核心收口：`AuditPlugin` 在更新/先查后 `Save` 路径无条件刷新 `update_time` 与（存在有效操作者时的）`update_user`、保护创建期只读 `create_*` 列（仅授权维护任务可通过 `WithSkipAudit` 跳过）、并保留合法零值 `status=0`；`TenantPlugin` 阻断常规上下文下的跨租户写入（`ErrCrossTenantWrite`，跨租户管理须显式使用 `WithCrossTenant`）；`000023` 迁移与 `VerifyPostgreSQLArchitectureRedlines` 确认全库 `public` Schema 0 外键、0 业务 `CHECK`、0 非内部触发器与 0 `GENERATED STORED` 生成列；`000025_background_cleanup_indexes.up.sql` 增补发件箱与日志表清理索引，`000030_log_system_hardening.up.sql` 仅增补 `blade_log_api`、`blade_log_error`、`blade_log_usual` 的多维查询与留存清理索引，不修改 `blade_commerce_*` 表结构；4 个独立 River Schema 由部署期 `scripts/cmd/migrate` 统一迁移校验。软删除查询过滤仍由各服务访问路径显式保证。
- PostgreSQL 路径下的高频持久化业务队列（`commerce` 充值入账/查单/退款与服务履约、`vpn` 到期订阅与流量周期）采用短事务 `FOR UPDATE SKIP LOCKED` 原子认领租约并保留 SQLite 等非 PG 测试分支的 CAS 回退；外部支付/面板/RPC 调用严格位于数据库事务与锁之外，且每条认领查询显式校验 `tenant_id` 与 `is_deleted = 0`。
- DataScope 通过 `database.WithDataScope(ctx, scope)` 显式注入，支持全部、自定义部门、本部门、本部门及子部门、本人和多角色合并范围，并与租户条件叠加；新增基础字段不代表自动启用数据权限。
- 修改客户端/报表目录元数据或相关升级迁移时，先读 [基础字段首轮实施记录](docs/database/base-fields-completion.md)，遵守历史 NULL 和原状态机的兼容边界。

### 3.6 统一配置、Nacos Profile 分层与单通道内网 RPC 安全 (`pkg/config`, `pkg/discovery`, `pkg/serviceboot`, `pkg/rpc`)
- **环境等级与 Fail-Closed 推导**：引导配置支持 `Profile`（仅允许 `dev` / `test` / `prod`），优先级为 `APP_ENV` 环境变量 > 引导文件 `Profile` > 默认 `prod`（未声明或非法值一律按严格模式阻断或归入 `prod`）。`-config-mode local` 仅用于离线单测与本地隔离调试。
- **三层后缀分层合并与命名空间绑定**：仓库源配置采用 `deploy/nacos/base/` + `overlays/` 零密钥合成架构，远端 Nacos 按第 1 层 `blade-common.yaml`（已作为全环境公共基线正式启用，运行时仍兼容缺省跳过） → `blade-common-{profile}.yaml`（必填） → `{service}-api-{profile}.yaml`（必填）顺序深度合并，服务内部 `Name` 保持 `{service}-api` 不变。Nacos `DEFAULT_GROUP` 零密钥红线由 `publish-nacos` 与 `checkarch` 双重门禁守卫。`NamespaceID` 显式配置优先（如本机 `dev-go`），缺省自动取 `Profile` 值，保证配置中心、服务发现与 `BLADE_RPC` 处于同一命名空间。
- **单通道 `BLADE_RPC` 与 `dev`/`prod` 分级 TLS 策略**：所有 Nacos 启动模式统一经 `serviceboot.ConfigureRPC` → `config.LoadRPCSecurity` → `rpc.ConfigureNacosSecurity` 从 Nacos `BLADE_RPC` 分组内存读取 `blade-rpc-security.json` 与 `{service}-rpc-credential.json`（不落本地快照），由前置一次性工具 `scripts/rpc-bootstrap.go` 幂等同步 Hydra Admin API 与 Nacos `BLADE_RPC`（不写入 `blade_auth_client` 业务表）。严禁重新引入 `BLADE_RPC_*` 文件挂载通道或 `blade-service-credential` 静态共享密钥：
  - `dev` Profile 保持东西向 Hydra 机器 OAuth2 JWT 默认开启，仅对回环（`127.0.0.1` / `localhost` / `::1`）与 RFC1918/ULA 私有内网豁免 gRPC TLS 及 Hydra/Nacos 的 `https://` 限制（底层 `DialContext` 防 DNS 重绑定，严禁对公网地址放行明文）；
  - `test`、`prod` 及缺省态强制全链路 gRPC TLS（内网 CA + `service-<name>` SAN）、`https://<host>/` Hydra Issuer 与远程 HTTPS Nacos 校验。
- **动态监听与热更新**：通过 `pkg/config.NewLoader().ListenConfig(nc, onChange)` 监听网关白名单与限流等业务动态配置推送（`pkg/rpc/` 保持启动期静态加载策略，不新增运行时策略热重载）。

### 3.7 gRPC 全链路追踪、负载均衡与熔断重试治理 (`pkg/rpc`, `pkg/trace`, `pkg/metrics`)
- **上下文与可观测透传**：`ClientUnaryInterceptor` 与 `ServerUnaryInterceptor` 自动透传 W3C `traceparent`、租户标识与 `BladeClaims` 用户身份 Metadata，自动创建 OpenTelemetry Client/Server Span 并调用 `metrics.RecordGRPC` 采集指标。
- **负载均衡与高可用弹性 (`DialWithConfig`)**：默认启用 `round_robin` 轮询负载均衡策略；内置并发安全的三态自适应熔断器 (`CircuitBreaker`：`Closed` / `Open` / `HalfOpen`，仅统计 `Unavailable`、`DeadlineExceeded`、`Internal`、`ResourceExhausted` 等系统级故障，忽略业务状态码) 与瞬态 `codes.Unavailable` 自动重试。

### 3.8 标准健康检查探针 (`pkg/health`)
- **双协议探针**：提供 `health.Checker` / `health.Manager`，同时支持 HTTP 存活与就绪探针（`/healthz/live`、`/healthz/ready`）及标准 gRPC 健康检查协议（`grpc.health.v1.Health`）。支持注册 PostgreSQL、Redis 等依赖的 `PingChecker`，任一依赖故障时就绪探针返回 HTTP `503 ServiceUnavailable` 或 gRPC `NOT_SERVING`。

### 3.9 泛型防击穿缓存 (`pkg/cache`)
- **双模自适应与防击穿**：`cache.Cache[T]` 支持 Redis 与进程内内存 TTL Map 双模自动回退；`GetOrLoad` 内置进程内 Singleflight 并发请求归并机制，防止热点 Key 失效瞬间高并发击穿底层数据库。

### 3.10 结构化参数校验、分布式锁、双模限流与对象存储 (`pkg/validator`, `pkg/lock`, `pkg/ratelimit`, `pkg/oss`)
- **参数校验 (`pkg/validator`)**：零外部依赖结构体标签校验器（支持 `required`, `min`, `max`, `len`, `email`, `phone`, `oneof` 及嵌套结构体校验），结合 `label` 标签返回 `*xerr.CodeError(400)` 友好中文提示。
- **分布式互斥锁 (`pkg/lock`)**：基于 Redis `SetnxEx` + Lua 原子脚本实现唯一持有者 Token 校验解锁与原子续期 (`Refresh`)，Redis 未初始化时自动降级为进程内并发安全内存锁。
- **双模限流器 (`pkg/ratelimit`)**：支持 Redis 毫秒级固定窗口 Lua 脚本与进程内内存回退限流，`RateLimitMiddleware` 默认按 `<tenantID>:<path>:<clientIP>` 维度限流，超限返回 HTTP `429 TooManyRequests`。
- **多租户对象存储 (`pkg/oss`)**：提供统一 `Provider` 接口（支持 `local`、`memory`、`s3`、`minio` 驱动），通过 `BuildTenantObjectKey` 强制按 `<tenant_id>/<YYYYMMDD>/<snowflake_id>_<filename>` 隔离存储并校验扩展名白名单与路径穿越。

### 3.11 异步领域事件契约、可插拔多驱动消息队列、分布式定时任务与脱敏操作审计日志 (`api/events`, `pkg/mq`, `pkg/job`, `pkg/auditlog`)
- **可插拔多驱动消息队列与发件箱治理 (`pkg/mq`, `pkg/redis`)**：`pkg/redis.NewUniversalClient()` 基于规范化连接快照统一创建 `go-redis` 客户端，支持 `node` / `cluster`（逗号多地址与单 Seed）与 `TLS: true`（TLS 1.2+），错误消息绝不含密码并为阻塞命令保留安全读取超时（默认 `30s` + `ContextTimeoutEnabled: true`）。`pkg/mq` 定义统一 `mq.Broker` 契约与 `RegisterDriver` 扩展机制，内置 **Redis Streams (`DriverRedis`) + Memory (`DriverMemory`) 双模自适应驱动 (`DriverAuto`)**；`DriverKafka` 等未注册驱动 Fail-Closed 返回 `ErrUnsupportedDriver`。`RedisStreamBroker` 支持 `SetRedis`/`InitRedis` 切换时自动刷新自管客户端；`WithBroadcast()` 改走 `XRevRangeN` 定锚 + 无消费组 `XREAD`（零孤儿消费组与历史重放）；Queue 模式内置 `XAUTOCLAIM` 周期回收 PEL（`PendingIdleTimeout=30s`、`ReclaimInterval=5s`、`ReclaimBatchSize=16`、`MaxDeliveries` 默认 `MaxRetries+3`）、条件安全 `XAck`（停机取消或 DLQ 失败严禁 `XAck`）及零 Pending 条件 `XGroupDelConsumer`；默认 `StreamMaxLen=50000` 并按 `80%` 阈值节流输出脱敏容量告警；`WithDelay` 延迟调度器先 `Publish`（保留原 `messageID`/`occurredAt`/`TenantID`/`TraceID`）成功再 `ZREM`，失败指数退避先 `ZADD` 再 `ZREM`（超 5 次转 `.dlq`）；全链路通过 `pkg/metrics` 上报 4 项低基数 MQ 指标（`blade_mq_publish_total`、`blade_mq_consume_total`、`blade_mq_consume_duration_seconds`、`blade_mq_stream_backlog`）；GORM 本地事务发件箱（`ExecuteInTx` / `OutboxRelay` / `NewOutboxRelayRunner` -> `blade_mq_outbox`）配合 `OutboxCleaner` 清理已投递过期记录并保持 `safeTick` Panic 隔离。
- **跨服务领域事件契约 (`api/events`)**：原进程内 `pkg/event` 已退役移除，领域事件载荷（如 `NoticePublishedEvent`）统一收敛在 `api/events/`，跨进程发布/订阅与优雅排空直接复用 `pkg/mq` 与 `pkg/lifecycle`。
- **PostgreSQL 原生分布式队列、周期调度与高频状态机 (`pkg/job`, `pkg/metrics`)**：
  - **`RiverRuntime`（基于 `riverqueue/river` MPL-2.0 + `riverpgxv5` + `robfig/cron/v3`）**：使用 `database.OpenPGXPool` 独立连接池在 PostgreSQL 上原生提供多副本自动选主、Cron（5/6 段、`CRON_TZ=`、宏）与固定周期调度（`AddPeriodicCron` / `AddPeriodicInterval`）、防重入队（`PeriodicJobOptions.UniqueOpts`）、指数退避重试及 `StopAndCancel` 优雅停机，无需 Redis 即可跨副本互斥；按服务隔离为 `river_auth`、`river_commerce`、`river_system`、`river_desk` 四个独立 Schema（`ValidateRiverSchema` 显式拒绝空串、`public`、`information_schema` 与 `pg_*`），Schema 建表与升级仅由部署期 `scripts/cmd/migrate` 执行（严禁在服务启动或请求期执行 DDL）；业务事务内原子入队复用 `InsertInGormTx` / `InsertInSQLTx`（基于 `riverdatabasesql`）。默认留存清理策略遵循“技术临时/中转表默认开（`auth` `blade_auth_email_flow` 与浏览器会话清理默认开，严禁触碰不可变审计表 `blade_auth_email_recovery`；`blade_mq_outbox` 由 `system` 默认开、`desk`/`commerce` 默认关防同库重复扫描），业务审计/邮件/异常/通用日志留存（`system` `LogRetentionCleanup.Enabled`，含 `UsualLogRetentionDays` 缺省 30 天）严格默认 `false` 按需显式开启”。
  - **`RunLoop` 隔离、可观测与兼容层**：存量高频业务状态机（`commerce` 充值入账/查单/退款与服务履约、`vpn` 订阅与流量切换）统一经 `job.RunLoop` 驱动，提供单轮 `defer recover()` Panic 隔离、脱敏堆栈日志与 `ctx.Done()` 优雅取消；River 内部日志默认经 `logger.SlogWithLevel("river", logger.LevelWarn)` 并入 `pkg/logger` 替代 `io.Discard`，内置 `RiverObservabilityMiddleware`（独立 OTel Root Span `"job/<kind>"`）与 `RiverErrorHandler`（区分中间失败、耗尽丢弃 `alert: true` 与 Panic，严禁记录 `job.EncodedArgs` 原文）；全站通过 `pkg/metrics` 上报 5 项后台任务黄金指标（`blade_job_runs_total`、`blade_job_duration_seconds`、`blade_job_last_success_timestamp_seconds`、`blade_job_in_flight`、`blade_job_backlog_items`）。原内存 `Scheduler` 仅保留作为不依赖 PG 的单测/夹具兼容层（支持 `StopWithContext` 在途取消）。
- **出站 HTTP 客户端与优雅停机编排 (`pkg/httpclient`, `pkg/lifecycle`)**：`httpclient.Client` 自动注入 W3C `traceparent` 与 `Blade-Tenant-Id`、采集 Prometheus 指标并内置三态熔断器与退避重试；`lifecycle.Manager` 按流量摘除、服务停机、后台 Worker 停止、MQ 排空与可观测刷盘五阶段编排 K8s 优雅退出。
- **字段级透明加密、结构体脱敏与 SSE 实时推送 (`pkg/crypto`, `pkg/sse`)**：`crypto.EncryptedString` 提供 GORM `AES-256-GCM` 透明落盘加密与 `BlindIndex` 盲索引，`crypto.MaskStruct` 支持按 `mask` 标签脱敏响应结构体；`sse.Hub` 提供多租户隔离的 Server-Sent Events 实时推送（对接 `/blade-desk/notice/stream`）。
- **敏感字段脱敏操作审计与异常日志管线 (`pkg/logpipeline`, `pkg/auditlog`, `pkg/errorlog`)**：对标 SpringBlade `blade_log_api`，`MaskJSON` 自动递归脱敏密码、密钥、Token、验证码（替换为 `"******"`）及手机号、身份证号，`auditlog.MaskRawQuery` 与 `errorlog.WithSensitiveKeys` 统一加固 URL Query 与自定义敏感键脱敏，`TruncateRunes` 与按 rune 截断堆栈防止多字节 UTF-8 截断与 PG 列宽溢出（`SQLSTATE 22001`）；`pkg/logpipeline.AsyncMQRecorder[T]`（及 `auditlog`/`errorlog.NewAsyncMQRecorder`，保留 `NewMQRecorder` 向后兼容）仅快照脱离 HTTP 请求取消生命周期的 `TenantID`/`TraceID`/`SpanContext` 在 `RWMutex` 读锁下非阻塞入队（默认 `BufferSize=1024`、`Workers=2`、`PublishTimeout=2s`），队列满、已关闭或后台发布失败立即降级脱敏 `LogRecorder` 并上报独立指标 `blade_logpipeline_events_total{service,topic,result}`（与底层 `pkg/mq` 的 `blade_mq_publish_total` 彻底解耦，消除双重计数）；`services/gateway` 严格按 `PhaseServerStop` -> `PhaseBackgroundWorker`（`DrainLogPipelines`）-> `PhaseMessageQueue`（`CloseWithContext`）优雅排空；`services/system` 消费 `"blade.audit.api"` 与 `"blade.log.error"` 时均具备基于雪花主键 `OnConflict(id) DoNothing` 的重投幂等落库保证，三类业务日志（`blade_log_api`/`blade_log_error`/`blade_log_usual`）全链路统一 UTC 写入与 RFC3339 查询输出，列表查询自动裁剪重负载大字段（`request_body`/`stack_trace`）并由 `GetAuditLog`/`GetErrorLog`/`GetUsualLog` 详情接口按租户严格隔离加载。

### 3.12 泛型表格导入导出与契约驱动声明式网关 (`pkg/excel`, `pkg/contract`, `pkg/gateway`, `services/gateway/internal/handler`)
- **泛型表格导入导出 (`pkg/excel`)**：`Export[T]` / `Import[T]` 基于 `excel:"column:<表头>;index:<列序>"` 结构体标签自动映射字段，输出带 UTF-8 BOM 的 CSV 流；`Import` 逐行调用 `validator.ValidateStruct` 并汇总返回带行号定位的 `ImportResult.Errors` 与 `ErrorSummary()` 中文提示。
- **契约优先与声明式网关内核 (`pkg/contract`, `pkg/gateway`, `scripts/gen-gateway.go`)**：新增或调整业务接口必须首先在 `api/proto/<domain>/v1/*.proto` 中声明 `blade.v1` 契约注解，随后执行 `.\scripts\gen_proto.ps1` 及 `go run ./scripts/sync-rpc-policies.go -write`、`go run ./scripts/gen-gateway.go -write`、`go run ./scripts/gen-openapi.go -write`。标准 CRUD/JSON/Query/IDList 接口统一由 `pkg/gateway.Endpoint[Req, Resp]` 与生成的 `<domain>_contract_gen.go` 承接，禁止新增手写 DTO/路由胶水或手改 `*_contract_gen.go`、`deploy/rpc/policies.json`、`api/openapi/openapi.yaml`；禁止引入外部 protoc 插件，禁止在 `pkg/rpc` 新增运行时 `Policies` 热重载监听。
- **逃生舱与历史兼容边界**：仅非标准协议（SSE、上传下载流、支付回调验签、Cookie 会话、多路由混合鉴权扇入）可标注 `custom_handler: true` 经强类型 `Hooks` 走 `WrapCustomHandler` 逃生舱；历史聚合兼容视图可使用 `VO_ADAPTER`。仅当路由确实无 1:1 RPC（如 `session/csrf`、`oauth/validate-token`、`user/export`、`user/import`）时才保留在网关原生路由与 `gen-openapi` 原生基线中（存量局部桥接工具 `bridge.go` 仅限原生/历史兼容辅助）。
- **模块化路由与门禁**：`routes.go` 仅保留全局中间件装配、基础设施探针、网关原生端点与各域 `register<Service>ContractRoutes` 调用（禁止按业务路径前缀硬编码治理分支）；`middleware/auth.go` 的 `DefaultBuiltinWhitelist` 仅保留 5 个基础设施路径，业务公开路径与 `optional_auth` 统一由 `ContractRuntime` 自动同步。任何变更必须通过 `check.ps1` / `check.sh` 中的三项 `-check` 门禁及 OpenAPI 路由覆盖测试（详见 [ADR-0005](docs/adr/0005-proto-contract-driven-gateway-and-rpc-policy.md)）。

### 3.13 统一运行日志与结构化可观测规范 (`pkg/logger`)
- **唯一运行日志入口与四路接管**：全仓 `pkg/` 底座与 8 个业务微服务统一使用 `pkg/logger`（基于 Go 标准库 `log/slog`，零新增第三方依赖；仅 `pkg/snowflake` 因处于 `logger -> jwt -> snowflake` 底层依赖环而使用原生 `log/slog` 并经 `slog.SetDefault` 自动统一输出）。所有服务入口通过 `serviceboot.InitLogger` / `logger.Init` 在加载配置后一次性初始化并接管四路出口：`pkg/logger`、`go-zero/logx`（先 `logx.SetUp` 消费 `setupOnce` 再挂载 `slogBridge`）、标准库 `log`（`slog.SetDefault`）与 River `slog.Logger`（`logger.SlogWithLevel("river", logger.LevelWarn)`）；Logging 段默认遵循代码基线（可按需在 Nacos 覆写）并支持 `LOG_LEVEL` / `LOG_FORMAT` 环境变量覆盖。单测捕获运行日志统一使用 `logger.CaptureForTest(t)`。
- **防回流禁令（CI 强制阻断）**：
  - **严禁** `pkg/`（仅豁免 `pkg/logger/` 与 `*_test.go`）及 `services/` 全部非测试 `.go` 代码直接导入 `"github.com/zeromicro/go-zero/core/logx"` 或调用 `logx.*`；
  - **严禁** `pkg/` 及服务端业务代码（`services/*/cmd/api/`、`services/*/internal/`；仅豁免 `*_test.go` 与显式登记的离线 CLI `services/auth/cmd/email-recovery/`、`services/commerce/cmd/vpn-renewal-audit/`、`services/vpn/cmd/renewal-audit/`）调用标准库 `log.Print*`/`log.Fatal*`/`log.Panic*` 或 `fmt.Print`/`fmt.Printf`/`fmt.Println`（含向 `os.Stdout`/`os.Stderr` 的 `fmt.Fprint*`；向内存缓冲区的 `fmt.Fprintf(&buf, ...)` 不受限）。
  - 以上规则由 `scripts/check-logging.go`（`scripts/internal/checklogging` AST 扫描器）接入 `scripts/check.ps1` 与 `scripts/check.sh`，违规即输出精确 `文件:行号` 并以非 0 退出码阻断。
- **静态 `msg` 与标准公共字段词表**：`msg` 必须为简短静态可读描述，严禁在 `msg` 中通过 `fmt.Sprintf` 拼接动态业务变量；动态维度统一通过 `logger.Component("...")`、`logger.Event("...")`、`logger.Err(err)`、`logger.ErrorCode(...)`、`logger.DurationMs(...)` 等结构化属性传递。顶层与公共字段遵循统一词表：`ts`（UTC `RFC3339Nano`）、`level`、`service`、`env`、`version`、`caller`、`trace_id`、`span_id`、`tenant_id`、`user_id`、`component`、`event`、`msg`、`duration_ms`、`error_code`、`error`、`http_method`、`http_route`、`http_status`、`biz_code`、`rpc_method`、`grpc_code`、`client_ip`、`sql`、`rows`、`slow_threshold_ms`、`stack`、`query`。业务附加属性不得与顶层自动注入键冲突（例如下游目标服务使用 `target_service`、目标租户使用 `target_tenant_id`）。
- **四级日志使用准则 (`DEBUG` / `INFO` / `WARN` / `ERROR`)**：
  - `DEBUG`：开发排障、健康探针 `/healthz/*`、`/metrics` 与高频明细；
  - `INFO`：服务启停、配置热更新成功、关键业务状态跃迁与正常请求边界宽事件；
  - `WARN`：4xx 客户端/业务预期拒绝、权限或机器鉴权拦截、慢 SQL、Redis/缓存可自愈降级与限流回退；
  - `ERROR`：5xx 内部系统故障、未恢复 Panic、数据持久化/MQ 投递失败等需要值班介入的异常；禁止同一错误在调用链多层重复记录多条 `ERROR`。
- **请求边界宽事件（Canonical Log Line）**：网关在 `Trace`/`Metrics` 之后挂载轻量脱敏 HTTP Access Log（不含请求体、Query 经 `auditlog.MaskRawQuery` 脱敏、归一化路由并回填 `tenant_id`/`user_id`/`biz_code`，覆盖 GET 与 401/403/429）；gRPC `ServerUnaryInterceptor` 输出 `event="grpc.request"` 宽事件并按状态码纠偏级别，确保每个入口请求产出 1 条高信息密度结构化记录。
- **脱敏与安全红线**：严禁在任何运行日志、错误摘要、堆栈或审计/异常表字段中输出明文密码、验证码、Token/JWT、Authorization/Cookie、密钥/私钥、数据库或 Redis DSN 凭据、邮件正文/收件人原文、对象存储签名 URL 或 River `job.EncodedArgs`；Panic 堆栈与 URL Query 必须经脱敏和按 rune 截断后再记录。


---

## 4. 开发工作流与静态检查红线

### 4.1 本地测试与质量检查
```powershell
# Windows 环境运行统一检查 (gofmt, go vet, go test)
.\scripts\check.ps1

# Linux / macOS 环境
./scripts/check.sh
```

### 4.2 质量红线
1. 任何新增或修改代码必须通过 `gofmt -l`、`go vet ./...` 与 `go test -v ./...` 检查。
2. 业务函数首参数必须显式传递 `context.Context`。
3. **注释规范 (Godoc Standard)**：
   - 每个包的 package 语句上方必须提供**包级注释 (Package Comment)**。
   - 所有首字母大写的**导出标识符（struct, interface, func, const, var）**必须编写完整中文注释，且以该标识符名称开头。
4. **数据库约束禁令**：严禁在任何新增迁移 DDL 或表结构中引入外键（`FOREIGN KEY`）、业务 `CHECK` 约束、触发器（`TRIGGER`）/存储过程及 `GENERATED STORED` 衍生列（详见 §3.5.5）。
5. **日志规范防回流红线**：统一使用 `pkg/logger` 输出静态 `msg` + 结构化字段，严禁在非豁免生产代码中直引 `go-zero/core/logx` 或在底座/服务端业务代码中调用标准库 `log.Print*`/`log.Fatal*`/`log.Panic*`、`fmt.Print*`，所有变更必须通过 `go run ./scripts/check-logging.go` 静态门禁（详见 §3.13）。

---

## 5. Agent 编码行为准则

1. **查证驱动**：任何假设或对现有架构的引用必须查验实际代码与文件，区分“已实现”和“规划中”。
2. **测试保障**：对 `pkg/` 底座或核心业务提交修改时，必须配套编写 `*_test.go` 并执行通过。
3. **渐进式重构**：修改应原子化，优先修复底层安全隐患与核心库并发隐患。
4. **GoLand 启动项**仅用于启动服务。构建、测试、迁移和诊断通过终端执行，禁止为脚本、工具及其他非服务任务新增 GoLand 启动项。若为当前任务创建临时脚本，用完即删，交付前确认已清理。

---

## Agent skills

### Issue tracker

Issues are tracked as local markdown files under `.scratch/<feature>/`. See `docs/agents/issue-tracker.md`.

### Triage labels

Default five canonical triage labels (`needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`). See `docs/agents/triage-labels.md`.

### Domain docs

Single-context layout (`GLOSSARY.md` at root, ADRs in `docs/adr/`). See `docs/agents/domain.md`.

