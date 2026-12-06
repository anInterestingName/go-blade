# go-blade — 云原生企业级 Go 微服务底座

`go-blade` 是对标 **SpringBlade / Saber** 企业级规范的云原生 Go 微服务开发平台（基于 **Go Workspace + gRPC/Protobuf 契约优先 + GORM + Nacos + OpenTelemetry** 构建）。

全栈内置**多租户物理隔离、五级 DataScope 行级数据权限、JWKS/HMAC 双模认证与 Token 实时黑名单吊销、可插拔多驱动消息队列（内置 Redis Streams + Memory 双模，支持 `RegisterDriver` 扩展）与事务发件箱（Transactional Outbox）、全链路追踪（HTTP -> gRPC -> GORM/MQ）、SSE 实时推送及敏感数据透明加解密/脱敏**。

完整的开发、联调、组件使用和生产部署说明见 [《go-blade 框架使用手册》](docs/manual/USER_MANUAL.md)。

---

## 1. 工程模块结构 (`go.work`)

`go.work` 统一纳入 `api`、`pkg`、`scripts` 与 8 个微服务共 **11 个 Go 模块**：

| 模块路径 | 职责说明 |
| :--- | :--- |
| `pkg/` | **全局通用技术底座**：包含 41 个纯技术无业务耦合的基础组件子包（含 `captcha`、`breaker`、`httputil`、`logpipeline`、`nacosv3`、`contract`、`gateway` 等），支持 Redis/外部中间件与进程内内存双模自适应降级 |
| `api/` | **契约中心**：统一管理 `blade/v1` 元模型及 `ai`、`auth`、`commerce`（含 `payment`/`promo`）、`desk`、`fulfillment`、`report`、`resource`、`settings`、`system`、`vpn` 共 **12 个 Protobuf Service（273 个 RPC）**、`api/events/` 事件契约与自动生成的 `api/openapi/openapi.yaml` |
| `scripts/` | **工具链与迁移模块**：独立 Go 模块（`github.com/go-blade/scripts`），承载全库 PostgreSQL 迁移 CLI（`scripts/cmd/migrate`）、契约与代码生成器（`sync-rpc-policies.go`、`gen-gateway.go`、`gen-openapi.go`）、`rpc-bootstrap.go`、`publish-nacos.go` 与检查/集成脚本 |
| `services/gateway/` | **统一 API 网关**：负责 CORS、OpenTelemetry 追踪、防高基数 Metrics、Nacos 动态白名单/限流热更新、防重放幂等、JWT/JWKS 鉴权、RBAC 权限守卫、操作审计与全局异常日志采集、OpenAPI 在线暴露 (`/openapi.yaml`)、SSE 实时推送及基于 `pkg/gateway` 声明式契约内核的 HTTP-gRPC 桥接 |
| `services/ai/` | **AI 提示词服务**：租户草稿、变量预览、普通/自动发布、不可变版本快照、停用和历史回滚；权限经 System RPC 实时校验，业务入口经 Gateway 暴露 |
| `services/commerce/` | **积分商城与支付**：商品、积分账户/账本、加密库存、原子兑换、现金充值与原路退款、履约协调；默认关闭，见[D批次交接](docs/database/commerce-points-d.md)与[充值契约](docs/commerce-payment-recharge-contract.md) |
| `services/vpn/` | **VPN 与履约服务**：提供面向 `Commerce` 的履约交付（`FulfillmentService`）及受控 VPN 面板管理、套餐目录与订阅生命周期能力 |
| `services/auth/` | **认证授权中心**：支持账号密码 + 图形验证码登录、防暴力破解连续密码错误临时锁定、Refresh Token Lua 原子单次轮换防重放、Token 黑名单吊销及 Ory Hydra OAuth 2.1 / OIDC 登录授权挑战流 |
| `services/system/` | **系统管理与权限中心**：提供租户 (`blade_tenant`)、用户及改密/按租户参数重置密码/批量导入导出 (`blade_user`)、岗位 (`blade_post`)、部门树 (`blade_dept`)、多级行政区划树 (`blade_region`)、角色与自定义数据权限 (`blade_role`)、菜单按钮 (`blade_menu`)、字典 (`blade_dict`)、受管运行时设置与系统动态参数 (`blade_param`)、标签 (`blade_tag`)、操作审计日志 (`blade_log_api`) 与全局异常日志 (`blade_log_error`) 管理 |
| `services/desk/` | **协同工作台与报表中心**：提供多租户通知公告 (`blade_notice`)、运营待办收件箱及基于 Transactional Outbox + MQ + SSE 的跨网关实时推送与报表目录管理 |
| `services/resource/` | **资源与附件中心**：提供多租户动态对象存储配置 (`blade_oss`，`secret_key` AES-256-GCM 透明加密) 与附件全生命周期元数据 (`blade_attach`) 管理，支持上传、预签名 URL 与运行时切换 MinIO/S3/Local 存储源 |
| `deploy/` | **生产交付清单**：包含 `sql/postgresql/`（版本化增量迁移与开发种子）、`docker-compose/`（PostgreSQL/Redis/Nacos/Jaeger/Prometheus/Grafana/MinIO/Kafka/Hydra）及 `k8s/` 生产编排清单 |

---

## 2. `pkg/` 核心底座组件矩阵

| 组件包 | 核心特性 |
| :--- | :--- |
| `pkg/response` & `pkg/xerr` | 对标 SpringBlade `Response[T]` 与 `IPage[T]` 分页结构；内部异常服务端打点、前端模糊化脱敏防泄露 |
| `pkg/snowflake` | `snowflake.ID` 自动 JSON 字符串序列化防前端 JS 精度丢失；`InitAutoNode` 支持 Redis 原子分配 + 本机指纹哈希双模分配 NodeID (0~1023) |
| `pkg/tenant` | `TenantPlugin` 在 GORM CRUD 阶段自动注入并过滤 `tenant_id`（`blade_tenant` 与 `blade_mq_outbox` 自动豁免） |
| `pkg/database` | 自动挂载 `TenantPlugin`、`AuditPlugin`（自动填充 `create_user`/`create_dept` 等）、`DataScopePlugin`（五级行级数据权限：`1:全部`/`2:自定义部门`/`3:本级部门`/`4:本级及子部门`/`5:仅本人`）与 `TracingPlugin`（GORM OpenTelemetry Span + SQL 指标） |
| `pkg/jwt` | 双 Token 类型隔离、Refresh Token Redis Lua 单次消费轮换、Ory Hydra JWKS RSA 动态公钥验签、`RevokeToken` 实时黑名单吊销 |
| `pkg/rpc` & `pkg/httpclient` | gRPC 与出站 HTTP 全链路自动透传 W3C `traceparent`、租户与用户身份；内置三态自适应熔断器 (`CircuitBreaker`) 与瞬态指数退避重试 |
| `pkg/mq` & `api/events` | 可插拔多驱动消息队列（内置 `Redis Streams + Memory` 双模，支持通过 `RegisterDriver` 注册外部驱动）及领域事件载荷契约（`api/events`）；支持 `WithGroup` 集群竞争消费与 `WithBroadcast` 全实例广播消费、`<topic>.dlq` 死信队列、`WithDelay` 延迟投递及 GORM `Transactional Outbox` (`blade_mq_outbox`) |
| `pkg/captcha`, `pkg/breaker`, `pkg/httputil`, `pkg/logpipeline`, `pkg/nacosv3` | 独立图形验证码生成与校验、通用三态自适应熔断器、HTTP 状态包装与响应工具、审计/异常公共日志异步管线、统一 Nacos v3 HTTP 客户端 |
| `pkg/contract` & `pkg/gateway` | Protobuf `blade.v1` 契约注册表与 Fail-Closed 校验、四段式声明式网关运行时内核（治理、严格解码、强类型 RPC、响应脱敏） |
| `pkg/cache` | 泛型双模缓存 `Cache[T]`，内置进程内 `Singleflight` 并发请求归并防止热点 Key 失效击穿 |
| `pkg/lock` & `pkg/ratelimit` | Redis Lua 原子持有者校验锁/续期 + 内存锁回退；Redis 毫秒级固定窗口 + 内存双模限流器 |
| `pkg/job` | 分布式定时任务调度器，支持 `RegisterInterval` 与标准 5/6 段 Cron 表达式 (`RegisterCron`)，默认结合分布式锁防多副本重跑 |
| `pkg/auditlog`, `pkg/errorlog` & `pkg/crypto` | `MaskJSON` 写请求脱敏落盘 `blade_log_api`；`ErrorLogMiddleware` 捕获 5xx/Panic 经 MQ 落盘 `blade_log_error`；`AES-256-GCM` GORM `EncryptedString` 透明加密、盲索引与 `MaskStruct` 脱敏 |
| `pkg/migration` | 零外部二进制依赖的版本化增量 SQL 迁移引擎（`blade_schema_migrations` + SHA-256 校验和防篡改拦截） |
| `pkg/excel` | 结构体标签驱动 (`excel:"column:...;index:N"`) 的泛型表格导入导出底座，支持 UTF-8 BOM CSV 流式读写与逐行 `pkg/validator` 校验，返回带行号定位的中文错误明细 |
| `pkg/sse` | 多租户与用户级路由隔离的 Server-Sent Events 实时流推送中心 |
| `pkg/health` & `pkg/lifecycle` | HTTP (`/healthz/live`, `/healthz/ready`) + gRPC 标准全依赖健康探针；5 阶段有序 K8s 优雅停机编排器 |

---

## 3. 快速验证与启动

### 3.1 运行全量静态检查与单元测试（无需外部容器依赖）
```powershell
# Windows（PowerShell 7）
pwsh -NoProfile -File .\scripts\check.ps1 -Cover -Fuzz

# Linux / macOS
bash ./scripts/check.sh --race --cover --fuzz
```

检查默认禁用测试结果缓存，并为每个测试包设置 3 分钟超时。JSON 测试事件、Fuzz 日志、覆盖率文件和 HTML 报告保存在 `dist/test-results/run-*/`；覆盖率按跨模块实际执行的语句并集合并，包含网关集成测试对下游服务的覆盖。可通过 `-TestTimeout` / `--timeout`、`-ReportDir` / `--report-dir` 调整。显式请求 race 时必须具备 GCC，检查不会静默跳过。

固定版本重新生成并核对 Protobuf：`pwsh -File scripts/check-proto.ps1` 或 `bash scripts/check-proto.sh`。工具版本为 protoc 36.0、protoc-gen-go v1.36.12、protoc-gen-go-grpc v1.6.2。

运行六个独立 Linux 进程与真实 PostgreSQL、Redis 的集成测试。

```powershell
go run ./scripts/integration.go
# 无 Redis / MQ 的独立进程验证
go run ./scripts/integration.go --minimal
# 真实 MinIO 原归属/删除、核心扩展业务及双 Gateway Redis Streams 验收
go run ./scripts/integration.go --acceptance
```

该命令需要 Docker，使用随机端口和独立 Compose 项目，在临时 PostgreSQL 中验证迁移及校验和。它覆盖提示词生命周期、租户权限、认证、审计落库和令牌吊销，并检查各服务收到 SIGTERM 后以 0 退出。`--minimal` 关闭 Redis/MQ。`--acceptance` 增加固定摘要的 MinIO、第二个 Gateway、对象删除与恢复、DataScope、注册与标签等场景。日志保存在 `dist/integration/<run>/`，CI 上传 PostgreSQL 报告。

需要临时浏览器验收时可在默认或 acceptance 命令后加 `--review`，测试通过后保留环境至创建本轮报告目录的 `review.done` 文件，默认两小时；可用 `--review-duration` 调整为1分钟至24小时，入口日志给出UTC截止时间，随后仍执行退出检查和清理。该模式不代替逐用例页面验收。

用户 CSV 导入会先校验全部数据；校验失败时不写入。保存阶段逐行处理，成功行保留，失败行不影响后续合法行；响应 `data.imported`、`data.ids`、`data.errors` 分别表示成功数、成功用户 ID 和失败行号。部分成功时 `success=false`，`code` / `msg` 表示首个错误，重试时只提交失败行。

### 3.2 启动本地中间件栈与容器构建

最小模式使用 PostgreSQL、Ory Hydra、Nacos、全部 8 个微服务与 Gateway。

```bash
docker compose -p blade-minimal-pg -f deploy/docker-compose/minimal.yml up --build -d --wait
```

受保护的部署使用 TLS 和 OAuth2 覆盖清单，可通过 Compose 启用 Commerce 与 VPN 履约。 [证书、机器客户端与发布步骤](docs/rpc-oauth2.md)

服务按环境共用 Nacos 引导，依次加载公共配置、服务专属配置和部署凭据。最小 Compose（`minimal.yml`）默认使用 `dev` 命名空间与 `bootstrap-compose.yaml` 并启用 Hydra 机器 JWT；本机直跑使用 `dev-go` 命名空间引导。 [Nacos 开发配置](deploy/nacos/README.md) · [按需启用基础能力](docs/optional-components.md)

```bash
# 启动完整联调中间件，业务数据库使用 PostgreSQL
docker compose -p blade-full-pg -f deploy/docker-compose/docker-compose.yml up --build -d

# 构建微服务镜像
docker build --build-arg SERVICE_NAME=gateway -t go-blade/service-gateway:latest .

# 部署至 Kubernetes：使用同一发布标签，先迁移，再更新八个服务及前置初始化 Job
pwsh -File deploy/k8s/apply.ps1 -Profile prod -ImageTag v1.2.3 -NacosHost blade-nacos.go-blade.svc.cluster.local
```

镜像、Nacos 和 Secret 准备要求见 [部署与运维指南](deploy/README.md)。
