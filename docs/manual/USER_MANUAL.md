# go-blade 框架使用手册

> 版本基线：仓库当前实现（Go Workspace、Go 1.26、gRPC/Protobuf、GORM、Nacos、OpenTelemetry）。
> 本手册中的命令均从仓库根目录执行。接口、配置和部署清单以当前代码为准；新增业务能力时，请同步更新 api/proto/、对应服务和本手册。

## 目录

1. [架构总览与快速上手](#1-架构总览与快速上手)
2. [从零开发一个微服务或业务模块](#2-从零开发一个微服务或业务模块)
3. [pkg 核心底座组件使用指南](#3-pkg-核心底座组件使用指南)
4. [内置核心微服务详解](#4-内置核心微服务详解)
5. [生产部署、运维与工程规范](#5-生产部署运维与工程规范)
6. [常见问题](#6-常见问题)

---

## 1. 架构总览与快速上手

### 1.1 框架定位

go-blade 是一个契约优先的 Go 微服务底座，设计目标是让服务拥有 SpringBlade/Saber 类似的企业级约定，同时保留 Go 的单体部署效率和显式依赖边界。

| 层次 | 当前实现 | 作用 |
| --- | --- | --- |
| 工作区 | go.work | 将 api、pkg、scripts 与八个微服务共 11 个模块放在同一工作区内开发和检查 |
| 契约 | Protobuf + gRPC | api/proto/<domain>/v1 统一定义 12 个业务域 Service（273 个 RPC）及 blade.v1 声明式注解 |
| HTTP | go-zero REST + pkg/gateway | 网关负责鉴权、协议转换、声明式严格解码/脱敏、统一响应和流量治理 |
| 持久化 | GORM + PostgreSQL 18 | 租户隔离、审计字段、DataScope、BaseEntity/TenantEntity 和 SQL tracing 通过插件注入 |
| 配置与发现 | 本地 YAML + Nacos | 本地配置可直接启动，配置了 Nacos 时支持远程覆盖和服务注册 |
| 可观测性 | OpenTelemetry + Jaeger + Prometheus | HTTP、gRPC、GORM 和消息链路共享 TraceID，并暴露指标 |
| 弹性 | Redis/外部中间件 + 内存回退 | 缓存、锁、限流、消息、雪花节点等组件在依赖不可用时可降级到进程内实现 |

基础能力按实际业务需求启用，无需部署整套中间件。最小模式仅需 PostgreSQL；Redis/MQ 关闭后可独立运行核心业务。本地状态适用于每种服务单副本，跨副本共享状态需启用相应依赖。完整说明见 [按需启用基础能力](../optional-components.md)。

### 1.2 工程目录

~~~text
go-blade/
├── api/                         # 独立契约模块 github.com/go-blade/api
│   ├── proto/                   # blade/v1 元模型与 12 个业务域 *.proto（ai/auth/commerce/desk/fulfillment/report/resource/settings/system/vpn）
│   ├── events/                  # 跨服务异步领域事件载荷契约
│   └── openapi/openapi.yaml     # 由契约自动生成的网关 OpenAPI 3.0.3 规范
├── pkg/                         # 独立公共底座模块 github.com/go-blade/pkg
│   ├── response/ xerr/ validator/ tenant/ database/ jwt/ captcha/
│   ├── contract/ gateway/ middleware/ ratelimit/ breaker/ httputil/ logpipeline/
│   ├── rpc/ discovery/ config/ nacosv3/ serviceboot/ settings/ fulfillment/
│   ├── trace/ metrics/ cache/ lock/ oss/ mq/ job/ sse/
│   └── auditlog/ errorlog/ crypto/ excel/ health/ lifecycle/ httpclient/ migration/
├── services/
│   ├── gateway/                 # HTTP 统一网关
│   ├── auth/                    # 认证、Token、Hydra challenge
│   ├── system/                  # 租户、用户、RBAC、DataScope、受管参数/设置、标签、审计与异常日志
│   ├── desk/                    # 通知公告、待办收件箱、报表目录与 SSE 事件源
│   ├── resource/                # 附件元数据和动态 OSS 配置
│   ├── ai/                      # AI 提示词草稿、预览、发布与版本回滚
│   ├── commerce/                # 积分商城、现金充值、原路退款与履约协调
│   └── vpn/                     # VPN 面板、套餐目录、订阅周期与履约交付
├── deploy/
│   ├── sql/postgresql/          # migrations/ 版本化增量迁移、seed/ 开发种子与 local/ 本地授权脚本
│   ├── docker-compose/          # minimal.yml、docker-compose.yml、可选 TLS/Hydra 覆盖编排
│   └── k8s/                     # Namespace、迁移与初始化 Job、Deployment、Service、HPA、Ingress
├── scripts/                     # 独立工具链模块 github.com/go-blade/scripts（cmd/migrate、契约生成器、rpc-bootstrap、check/integration）
├── docs/                        # ADR、Agent 文档和本使用手册
├── go.work                      # 统一纳入 11 个模块
└── Dockerfile                   # 统一多阶段构建（8 个服务 + migrate + rpc-bootstrap + nacos-publish）
~~~

服务内部遵循 cmd/ 薄入口、internal/config 配置、internal/handler HTTP 接入、internal/server gRPC 实现、internal/logic 业务逻辑、internal/model 持久化模型、internal/svc 依赖上下文的边界。服务之间只通过 api 中的 RPC 契约通信，禁止跨服务引用对方的 internal 包。

### 1.3 快速验证与最小运行模式

安装 Go 1.26 或更高版本并进入仓库根目录，然后运行：

~~~powershell
.\scripts\check.ps1
~~~

Linux/macOS：

~~~bash
./scripts/check.sh
~~~

脚本对 `scripts` 模块及全部 10 个核心模块（`api`、`pkg` 与 8 个微服务）执行 `gofmt`、`go vet`、`go test`，并强制校验 Protobuf 桩文件及三项契约门禁（`sync-rpc-policies.go -check`、`gen-gateway.go -check`、`gen-openapi.go -check`）。

最小 Compose 启动 PostgreSQL 18、Ory Hydra、Nacos 3.2.2（开启鉴权）、`nacos-publish`、`rpc-bootstrap` 与全部 8 个微服务：

~~~powershell
docker compose -p blade-minimal -f deploy/docker-compose/minimal.yml up --build -d --wait
~~~

> 注意：`minimal.yml` 已内置 Hydra 与 `rpc-bootstrap`，不要再与 `docker-compose.hydra.yaml` 叠加使用。如需完整中间件联调（Redis、Kafka、MinIO、Jaeger、Prometheus、Grafana），请使用 `docker-compose.yml`（可按需与 `docker-compose.hydra.yaml` 组合）。

也可单独启动网关验证存活探针：

~~~powershell
go run ./services/gateway/cmd/api -config-mode local -f ./services/gateway/etc/gateway.yaml
Invoke-RestMethod http://127.0.0.1:8080/ping
Invoke-WebRequest http://127.0.0.1:8080/healthz/live
~~~

普通 YAML 默认关闭 Redis/MQ，并使用空的追踪 Endpoint。缓存、锁、限流、验证码和令牌状态在本进程运行；MQ 关闭时不创建 Broker、消费者或 OutboxRelay，不新增 Outbox 事件，网关权限每次直查，日志写入 logx，实时 SSE 返回 code=503。网关的就绪探针还会检查已配置的 Auth/System，单独启动网关时这些依赖未就绪会返回 503。

### 1.4 完整中间件联调

需要扩展能力时，在对应环境的 Nacos 配置中启用 Redis、MQ 等组件并提供连接信息。Gateway 使用 `Upstreams.<服务>.Enabled` 控制可选服务。离线本地模式可以用 `UPSTREAM_DESK_TARGET` 和 `UPSTREAM_RESOURCE_TARGET` 设置 Desk 与 Resource 地址。

~~~bash
docker compose -f deploy/docker-compose/docker-compose.yml up -d
~~~

基础编排包含 PostgreSQL 18（5432，运行库 `blade` 与 Nacos 配置库 `blade_nacos`）、Redis 7（6379）、Nacos 3.2.2（18848/19848/18880）、Jaeger（16686、4317、4318）、Prometheus（9090）、Grafana（3000）、MinIO（9000/9001）和 Kafka KRaft（9092）。`postgres-seed` 会自动执行 `deploy/sql/postgresql/migrations/` 版本化迁移与开发种子。

如需搭配完整中间件启用 Ory Hydra OAuth2/OIDC：

~~~bash
docker compose -f deploy/docker-compose/docker-compose.yml -f deploy/docker-compose/docker-compose.hydra.yaml up -d
~~~

Hydra 使用独立容器内的 PostgreSQL，公共 API 为 4444，管理 API 为 4445。开发编排使用 `--dev` 和 HTTP 地址；上线前或启用 `minimal.yml + rpc-tls.override.yml` 时必须替换密钥、启用 TLS，并重新配置 issuer、login、consent 和 logout URL。

全部 8 个微服务的默认端口（HTTP / gRPC）：
- `gateway`: HTTP 8080
- `auth`: HTTP 8888 / gRPC 9001
- `system`: HTTP 8889 / gRPC 9002
- `desk`: HTTP 8890 / gRPC 9003
- `resource`: HTTP 8891 / gRPC 9004
- `ai`: HTTP 8892 / gRPC 9005
- `commerce`: HTTP 8893 / gRPC 9006
- `vpn`: HTTP 8894 / gRPC 9007

示例离线本地启动命令：

~~~powershell
go run ./services/auth/cmd/api -config-mode local -f ./services/auth/etc/auth.yaml       # HTTP 8888，gRPC 9001
go run ./services/system/cmd/api -config-mode local -f ./services/system/etc/system.yaml # HTTP 8889，gRPC 9002
go run ./services/desk/cmd/api -config-mode local -f ./services/desk/etc/desk.yaml       # HTTP 8890，gRPC 9003
go run ./services/gateway/cmd/api -config-mode local -f ./services/gateway/etc/gateway.yaml # HTTP 8080
~~~

默认种子账号为 admin，密码为 admin123，租户为 000000。验证码是动态图片，自动化测试应使用测试夹具或替换验证码依赖，不能把固定验证码写入生产脚本。

### 1.5 请求约定

- 租户请求头为 Blade-Tenant-Id，缺省值为 000000。网关会把租户上下文透传到 gRPC Metadata；服务内部使用 tenant.FromTenant(ctx) 读取。
- 访问令牌可放在 Blade-Auth: <access_token>，也兼容 Authorization: Bearer <access_token>。
- JSON 字段采用 snake_case。登录、刷新等少数入口同时兼容 camelCase，客户端统一使用 snake_case 可减少差异。
- 所有业务 HTTP 返回统一为 {"code":200,"success":true,"msg":"操作成功","data":...}；分页数据位于 data.records、data.total、data.size、data.current、data.pages。
- 雪花 ID 在网关 JSON 中序列化为字符串，前端必须按字符串保存和传递，不要转换成 JavaScript Number。
- 响应头可能包含 X-Trace-Id，排查问题时将它与日志、Jaeger 查询条件一起提供。

---

## 2. 从零开发一个微服务或业务模块

下面以新增 report 领域为例，名称可替换为实际业务域。

### Step 1：契约先行

在 api/proto/report/v1/report.proto 定义消息和服务。字段优先使用稳定的基础类型，ID 使用 int64，HTTP 输出由网关视图对象转换成字符串。

~~~protobuf
syntax = "proto3";
package report.v1;
option go_package = "github.com/go-blade/api/proto/report/v1;reportv1";

message GetReportRequest { int64 id = 1; }
message Report { int64 id = 1; string tenant_id = 2; string title = 3; }
message GetReportResponse { Report report = 1; }

service ReportService {
  rpc GetReport(GetReportRequest) returns (GetReportResponse);
}
~~~

生成代码：

~~~powershell
.\scripts\gen_proto.ps1
~~~

~~~bash
./scripts/gen_proto.sh
~~~

脚本需要 protoc、protoc-gen-go 和 protoc-gen-go-grpc。生成后检查 report.pb.go 和 report_grpc.pb.go 是否与 .proto 在同一目录，并运行 gofmt。不要直接修改生成文件。

### Step 2：模型、租户列和仓储

业务表默认包含 tenant_id、标准审计字段、status 和 is_deleted。主键使用 snowflake.ID。模型的 GORM 标签应声明主键、列名、租户索引和审计列，并提供 TableName 返回 blade_report。

~~~go
type Report struct {
    ID         snowflake.ID
    TenantID   string
    Title      string
    CreateUser snowflake.ID
    CreateDept snowflake.ID
    CreateTime time.Time
    UpdateUser snowflake.ID
    UpdateTime time.Time
    Status     int16
    IsDeleted  int16
}

func (Report) TableName() string { return "blade_report" }
~~~

使用 database.InitGorm(database.Config{...}) 初始化数据库。默认会挂载租户、审计和 DataScope 插件；只有明确理解跨租户用途时才关闭插件。

敏感字段使用 crypto.EncryptedString；需要等值查询时另外保存 crypto.BlindIndex(明文) 的结果到索引列。生产启动时调用 crypto.SetGlobalKey 注入来自 Secret 的主密钥。更换密钥需要规划密文迁移，盲索引也会随密钥变化。

### Step 3：业务逻辑和 gRPC 服务

每个业务函数第一个参数显式接收 context.Context，并从上下文取得租户、Claims 和 Trace。业务可预期错误使用 xerr.NewCodeError：

~~~go
func (l *ReportLogic) Get(ctx context.Context, id int64) (*Report, error) {
    tenantID := tenant.FromTenant(ctx)
    var report Report
    err := l.db.WithContext(ctx).
        Where("tenant_id = ? AND id = ?", tenantID, id).
        First(&report).Error
    if errors.Is(err, gorm.ErrRecordNotFound) {
        return nil, xerr.NewCodeError(xerr.DataNotExist, "报告不存在")
    }
    if err != nil {
        return nil, err
    }
    return &report, nil
}
~~~

gRPC 服务实现应把业务错误转换为 xerr.ToGrpcError(err)，网关再由 response.ResultResponse 还原业务码；未知错误只向客户端返回模糊化的 500 文案。

服务入口应复用 rpc.NewServer、health.NewChecker、health.RegisterGRPCHealthServer 和 lifecycle.NewManager。退出时先摘流量，再停止 HTTP/gRPC，最后关闭 MQ 和观测资源。

### Step 4：网关路由与中间件

网关新增路由时同步完成四件事：定义 HTTP 路由和请求/响应 VO；解析 JSON 或 query 参数并调用 validator.ValidateStruct；调用下游 gRPC 客户端并用 response.ResultResponse 输出；对写请求配置 RBAC 权限码，并确认审计中间件能够读取和恢复请求体。

当前中间件执行顺序为：CORS → Trace → Metrics → RateLimit（启用时）→ Idempotent → JWT/JWKS Auth → 权限缓存加载 → Audit。自定义中间件要明确放置位置，避免在鉴权之前读取用户 Claims。

~~~go
type SaveReportRequest struct {
    Title string
}

if err := validator.ValidateStruct(r.Context(), &req); err != nil {
    response.ResultResponse(r.Context(), w, nil, err)
    return
}
~~~

输出前使用 crypto.MaskStruct 或 mask 标签，禁止将密码、密钥、Token、验证码和未脱敏身份证号写入响应或审计日志。

---

## 3. pkg 核心底座组件使用指南

### 3.1 响应、错误和参数校验

~~~go
page := response.NewIPage(records, total, current, size)
response.ResultResponse(ctx, w, page, nil)
return xerr.NewCodeError(xerr.DataAlreadyExist, "报告标题已存在")
~~~

常用错误码：200 成功、400 参数错误、401 未授权、403 无权限、404 不存在、500 内部错误；业务码包括 40001 Token 过期、40002 Token 无效、40003 租户不存在、40004 用户不存在、40005 密码错误、40006 验证码错误、40007 数据不存在、40008 数据已存在。不要在 Handler 中直接返回 err.Error()，ResultResponse 会记录未知错误并只输出安全文案。

validator 支持 required、min、max、len、email、phone、oneof，并递归校验嵌套结构体和切片。label 优先于 json 作为错误提示字段名：

~~~go
type Login struct {
    Account string
    Email   string
    Phone   string
    Status  int
}
err := validator.ValidateStruct(ctx, &Login{Account: ""})
~~~

### 3.2 租户、数据库和数据安全

请求头：

~~~http
Blade-Tenant-Id: 100001
~~~

服务内部：

~~~go
ctx = tenant.WithTenant(ctx, "100001")
tenantID := tenant.FromTenant(ctx) // 未设置时为 "000000"
~~~

GORM TenantPlugin 会在带 tenant_id 的模型查询与更新中追加过滤条件，在创建和批量创建时自动填充租户并拒绝与上下文不一致的跨租户写入（`ErrCrossTenantWrite`，除非显式使用 `WithCrossTenant`）；blade_tenant 和 blade_mq_outbox 等全局/技术表由组件显式豁免。跨租户后台任务必须显式设计，不能通过拼接 SQL 绕过插件。

~~~go
db, err := database.InitGorm(database.Config{
    Driver: "postgres",
    Host: "127.0.0.1", Port: 5432,
    User: "blade", Password: "<secret>", Database: "blade",
    MaxOpenConns: 100, SlowThreshold: 200 * time.Millisecond,
})
~~~

新业务写模型优先嵌入 `database.BaseEntity` 或 `database.TenantEntity`。`AuditPlugin` 在 Create 阶段从 `jwt.FromClaims(ctx)` 填充零值审计字段并保留合法零值 `status=0`；在 Update / `Save` 阶段无条件刷新 `update_time` 与（存在有效操作者时的）`update_user`，并保护创建期只读列 `create_user`/`create_dept`/`create_time` 不被普通更新覆盖（授权维护任务可通过 `database.WithSkipAudit(ctx)` 跳过）。`DataScopePlugin` 支持：

| 值 | 语义 |
| --- | --- |
| 1 | 全部数据 |
| 2 | 自定义部门，使用部门 ID 列表 |
| 3 | 本级部门 |
| 4 | 本级及子部门 |
| 5 | 仅本人（create_user） |

需要下推数据权限时使用 database.WithDataScope(ctx, scope)。模型应保留 dept_id 或 create_dept、create_user，否则对应范围无法生成有效过滤条件。TracingPlugin/GormLogger 会记录 SQL span 和慢查询，敏感参数不要写进日志。

~~~go
if _, err := snowflake.InitAutoNode(ctx, "service-report"); err != nil {
    return err
}
id := snowflake.NextID()
~~~

有 Redis 时通过 blade:snowflake:node:<service> 的 INCR 分配 0~1023 节点；Redis 不可用时使用主机名、IP、PID 和服务名的 FNV-1a 指纹。进程启动时尽早初始化节点。

~~~go
_ = crypto.SetGlobalKey(os.Getenv("BLADE_CRYPTO_MASTER_KEY"))
ciphertext, _ := crypto.Encrypt("secret")
plaintext, _ := crypto.Decrypt(ciphertext)
index := crypto.BlindIndex("13800138000")
~~~

EncryptedString 实现 GORM driver.Valuer/sql.Scanner，落库时 AES-256-GCM 加密，读取时透明解密；BlindIndex 是 HMAC-SHA256 等值索引。mask 标签可配合 MaskStruct 做响应脱敏。加密列不能直接用于普通 SQL 等值查询，应查询盲索引列。

### 3.3 认证、鉴权和流量治理

令牌载荷使用 jwt.BladeClaims，字段包括 TenantID、UserID、DeptID、RoleID、RoleName、Account、UserName 和 Token category。登录签发 access_token 与 refresh_token；刷新由 Redis Lua 脚本单次消费，旧 Refresh Token 不能重复使用；登出调用 jwt.RevokeToken，网关后续解析会立即拒绝黑名单令牌。

Hydra 模式使用 JWKSValidator 拉取 /.well-known/jwks.json，HMAC 本地模式使用 JWTHandler。生产网关推荐 CompositeValidator，先验签 JWKS，再按策略回退 HMAC；两种密钥的 issuer、过期时间和 Token 类型都必须校验。

~~~http
GET /blade-system/user/info HTTP/1.1
Host: 127.0.0.1:8080
Blade-Tenant-Id: 000000
Blade-Auth: eyJ...
~~~

网关内置 CORS、Auth、RBAC 和 Idempotent 中间件。写请求必须有匹配按钮权限，例如 user:add、role:grant；重复请求可由幂等中间件按请求键短时间拦截。不要把幂等键设计为全局固定值。

~~~go
limiter := ratelimit.NewLimiter(ratelimit.Config{
    Rate: 100, Window: time.Minute,
})
server.Use(ratelimit.RateLimitMiddleware(limiter, nil))
~~~

超限响应为 HTTP 429。多副本生产环境必须确认 Redis 已连接，否则每个副本的内存窗口彼此独立。

### 3.4 配置、服务发现和通信治理

~~~go
var cfg Config
if err := config.LoadConfig(ctx, "etc/service.yaml", &cfg); err != nil {
    return err
}
~~~

配置结构体实现 GetNacos() config.NacosConfig 且包含有效 Nacos 配置时，LoadConfig 先读取本地 YAML，再使用 Nacos DataID/Group/Namespace 内容覆盖。通过 NewLoader().ListenConfig 注册热更新回调。动态回调只更新可变配置，连接池、监听端口和密钥等不可热切换项应重启服务。

discovery.NacosRegistry 负责注册/注销实例，RegisterNacosResolver 注册 gRPC Resolver，客户端目标可使用 nacos:///service-auth。服务关闭时先注销 Nacos，再停止服务器。

~~~go
conn, err := rpc.DialWithConfig(rpc.ClientConfig{
    Target: "127.0.0.1:9001", Timeout: 5000,
    MaxRetries: 2,
})
~~~

默认 round_robin；三态熔断器只统计 Unavailable、DeadlineExceeded、Internal、ResourceExhausted 等系统级故障，业务错误不会打开熔断。重试只针对瞬态 Unavailable，业务写操作仍需自行保证幂等。

~~~go
client := httpclient.NewClient(httpclient.Config{
    Timeout: 5 * time.Second, MaxRetries: 2,
})
req, _ := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
resp, err := client.Do(req)
~~~

出站请求自动注入 traceparent 和 Blade-Tenant-Id。对不可重试的 POST、支付和扣款请求应关闭自动重试或设置幂等键。

### 3.5 缓存、锁、对象存储

#### pkg/cache

~~~go
cache := cache.NewCache[User](cache.Options{DefaultTTL: 10 * time.Minute})
user, err := cache.GetOrLoad(ctx, "user:1001", 10*time.Minute, func(ctx context.Context) (User, error) {
    return loadUser(ctx, 1001)
})
~~~

GetOrLoad 使用进程内 singleflight 合并同一进程的并发 miss；Redis 存在时不同实例共享数据，Redis 不可用时只保存在本机。读取空值和删除键时同时清理两种存储。

#### pkg/lock

~~~go
lock, err := lock.Acquire(ctx, "report:generate:1001", 30*time.Second)
if err != nil {
    return err
}
defer lock.Unlock(context.Background())
~~~

Redis 模式使用 SETNX EX 和 Lua 持有者校验解锁/续期；无 Redis 时使用进程内锁。必须保留持有者校验，禁止直接 DEL 他人锁；长任务要定期 Refresh 或设置足够 TTL。

#### pkg/oss

~~~go
provider, err := oss.NewProvider(oss.Config{
    Driver: "minio", Endpoint: "http://127.0.0.1:9000",
    AccessKey: "minioadmin", SecretKey: "minioadmin", BucketName: "blade",
})
key, err := oss.BuildTenantObjectKey(tenant.WithTenant(ctx, "100001"), "avatar.png")
~~~

支持 local、memory、s3、minio。对象键固定为 <tenant_id>/<YYYYMMDD>/<snowflake_id>_<filename>；组件会校验扩展名白名单、控制字符和路径穿越。不要接受客户端传入完整对象键，也不要把本地 BaseDir 直接暴露为静态目录。

### 3.6 事件、MQ、Outbox、任务和 SSE

#### pkg/mq

~~~go
broker, err := mq.NewBroker(mq.Config{Driver: mq.DriverAuto, ServiceName: "service-report"})
if err != nil {
    return err
}
defer broker.Close(context.Background())

_ = broker.Subscribe("report.created", func(ctx context.Context, msg mq.Message) error {
    return handleReportCreated(ctx, msg)
}, mq.WithGroup("report-workers"))

_ = broker.Publish(ctx, "report.created", payload, mq.WithDelay(5*time.Second))
~~~

DriverAuto 优先使用 Redis Streams，无 Redis 时回退 Memory；也可显式指定 `memory` 或 `redis`。`DriverKafka` 等外部驱动标识须先通过 `mq.RegisterDriver` 注册真实实现，未注册时 Fail-Closed 返回 `ErrUnsupportedDriver`。WithGroup 是集群竞争消费，WithBroadcast 是每个实例都收到消息，适合网关权限缓存失效；失败消息进入 `<topic>.dlq`。消息信封自动透传 TenantID、TraceID 和 traceparent。

#### 本地事务发件箱

~~~go
err := mq.ExecuteInTx(ctx, db, "report.created", payload, func(tx *gorm.DB) error {
    if err := tx.Create(&report).Error; err != nil {
        return err
    }
    return nil
})
~~~

事务提交后消息写入 blade_mq_outbox，OutboxRelay 扫描并投递；事务回滚时不会产生脏消息。Relay 是最终一致性机制，消费者仍要幂等，并监控 pending、failed 和 retry_count。

#### api/events（领域事件载荷契约）

原进程内 `pkg/event` 已退役，跨服务领域事件载荷结构体（如 `events.NoticePublished`）统一收敛在 `api/events/`，跨进程发布/订阅与优雅排空直接复用 `pkg/mq` 与 `pkg/lifecycle`。

#### pkg/job

~~~go
scheduler := job.NewScheduler()
_ = scheduler.RegisterCron("report-cleanup", "0 */5 * * * *", func(ctx context.Context) error {
    return cleanup(ctx)
}, job.WithTimeout(30*time.Second))
scheduler.Start(ctx)
defer scheduler.Stop()
~~~

支持固定间隔、5/6 段 Cron、@daily、@hourly 和 @every。默认使用 blade:job:lock:<name> 分布式锁，多个副本只有一个执行；任务 panic 会被恢复并记录。需要立即执行可调用 RunOnce。

#### pkg/sse

网关公告流为 GET /blade-desk/notice/stream，需要有效访问令牌。标准事件包含 id、event 和多行 data，连接建立后先发送 connected 事件。Hub 按租户隔离，也可按用户单播：

~~~go
hub.BroadcastToTenant("100001", sse.Event{
    Event: "notice.published",
    Data:  map[string]any{"id": noticeID},
})
~~~

SSE 连接必须处理断线重连和 Last-Event-ID 业务策略；Hub 本身只负责当前进程在线连接管理，跨网关广播应通过 MQ。

### 3.7 可观测性、审计和生命周期

- pkg/trace：HTTP、gRPC、出站 HTTP 和 MQ 统一使用 W3C traceparent；日志通过上下文关联 TraceID。
- pkg/metrics：暴露 /metrics，指标标签禁止使用用户 ID、完整 URL 或其他高基数字段。
- pkg/auditlog：写请求自动记录方法、路径、用户、租户、状态码、耗时和 TraceID；MaskJSON 递归处理 password、secret、token、captcha、手机号和身份证号。默认主题为 blade.audit.api，system 服务消费后落到 blade_log_api。
- pkg/health：/healthz/live 表示进程存活；/healthz/ready 会检查注册的 PostgreSQL/Redis 等依赖，故障返回 503；同时提供 gRPC Health 协议。
- pkg/lifecycle：建议按 TrafficDrain → ServerStop → WorkerStop → MessageQueue → Observability 注册关闭动作，使用统一超时，避免直接 os.Exit 丢失消息和 span。

### 3.8 表格导入导出（pkg/excel）

pkg/excel 提供泛型 `Export[T]` 与 `Import[T]`：结构体字段通过 `excel:"column:表头;index:列序"` 标签映射列，`Export` 输出带 UTF-8 BOM 的 CSV 流（Excel 打开中文不乱码），`Import` 逐行解析后自动执行 `validator.ValidateStruct`，并汇总带行号定位的中文错误明细。

~~~go
type userRow struct {
    Account string `excel:"column:登录账号;index:0" validate:"required,min=3,max=45" label:"登录账号"`
    Phone   string `excel:"column:手机号码;index:4" validate:"phone" label:"手机号码"`
}

// 导出：records 为任意结构体切片
_ = excel.Export(w, records)

// 导入：合法行进入 Records，非法行进入 Errors（含行号）
res, err := excel.Import[userRow](ctx, reader)
if res.HasErrors() {
    return xerr.NewCodeError(xerr.RequestParamError, res.ErrorSummary())
}
~~~

网关已内置 `GET /blade-system/user/export`（按当前租户与五级 DataScope 导出，可选 `mask=true` 脱敏手机号/邮箱）与 `POST /blade-system/user/import`（multipart 上传，逐行校验后批量建号并应用租户 `account.initPassword`）。

---

## 4. 内置核心微服务详解

### 4.1 services/gateway

网关默认端口 8080，负责 HTTP API、鉴权、RBAC、限流、幂等、审计、SSE 和 gRPC 协议转换。Handler 按业务域组织为 `routes.go`（中间件装配与全局/原生路由注册）、`contract_runtime.go`、`*_contract_gen.go`（由 `scripts/gen-gateway.go` 自动生成并经 `pkg/gateway.Endpoint` 声明式承载标准 CRUD/Query/JSON_STRICT/VO_ADAPTER 接口）、以及少量非标准协议逃生舱与原生端点（如 SSE、上传下载、支付回调验签、Cookie/CSRF 会话、CSV 导入导出）。完整接口定义与路径详见自动生成的 `api/openapi/openapi.yaml`（在线 `/openapi.yaml`）。核心域路由摘要如下：

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | /ping | 返回 pong |
| GET | /healthz/live、/healthz/ready | 存活/就绪探针 |
| GET | /metrics | Prometheus 指标 |
| GET | /blade-auth/oauth/captcha | 获取验证码 |
| POST | /blade-auth/oauth/token | 账密登录，签发双 Token |
| POST | /blade-auth/oauth/refresh-token | 单次消费 Refresh Token |
| GET | /blade-auth/oauth/validate-token | 校验当前 Access Token |
| GET/POST | /blade-auth/oauth/login | Hydra 登录 challenge 查询/接受 |
| POST | /blade-auth/oauth/consent | Hydra consent challenge |
| POST | /blade-auth/oauth/logout | Hydra 登出或本地 Token 吊销 |
| GET/POST | /blade-system/tenant/{info,list}、/submit、/remove | 租户管理 |
| GET/POST | /blade-system/user/{info,list}、/submit、/remove | 用户管理 |
| GET/POST | /blade-system/dept/tree、/submit、/remove | 部门管理 |
| GET/POST | /blade-system/role/list、/submit、/remove、/grant、/grant-datascope | 角色、菜单和 DataScope 授权 |
| GET/POST | /blade-system/menu/{routes,tree}、/submit、/remove | 动态路由和菜单 |
| GET/POST | /blade-system/dict/list、/submit、/remove | 字典 |
| GET | /blade-system/log/api/list | API 审计日志分页查询 |
| GET | /blade-system/log/error/list | 全局异常日志分页查询 |
| GET/POST | /blade-system/param/list、/submit、/remove | 系统参数 |
| GET/POST | /blade-system/post/list、/submit、/remove | 岗位管理 |
| GET/POST | /blade-system/region/tree、/list、/submit、/remove | 多级行政区划树 |
| GET/POST | /blade-system/user/export、/import | 用户表格导出与批量导入 |
| GET/POST | /blade-desk/notice/{list,detail}、/submit、/remove | 通知公告 |
| GET | /blade-desk/notice/stream | 多租户 SSE 实时流 |
| POST/GET | /blade-resource/oss/endpoint/put-file、/presigned-url | 对象存储上传和预签名 URL |
| GET/POST | /blade-resource/attach/list、/remove | 附件元数据查询与删除 |
| GET/POST | /blade-resource/oss/list、/submit、/remove、/enable | 多租户 OSS 配置管理 |

写接口通过 requireWritePerm 校验权限，例如 user:add、dept:add、role:grant、notice:add。管理员更新角色菜单后，网关通过 blade.system.rbac.changed 广播让各副本清理权限缓存。

### 4.2 services/auth

认证服务 HTTP 默认 8888、gRPC 9001。登录顺序为：读取租户 → 校验验证码 → 查询用户 → bcrypt 校验密码 → 签发 Access/Refresh Token。/blade-auth/oauth/logout 可处理 Hydra logout challenge，也可直接吊销当前 Access Token。

Hydra 授权流：

1. Hydra 将 login_challenge 重定向到 /blade-auth/oauth/login；
2. auth 查询 challenge，若 skip=true 可直接接受；
3. 用户提交租户、账号、密码和验证码到 POST /blade-auth/oauth/login；
4. consent 页面提交 scope 到 POST /blade-auth/oauth/consent；
5. Hydra 按 issuer 和 JWKS 签发令牌，网关使用 JWKSValidator 验签。

### 4.3 services/system

system 服务 HTTP 默认 8889、gRPC 9002，负责 blade_tenant、blade_user、blade_dept、blade_role、blade_menu、blade_dict、blade_param、blade_post、blade_region、blade_log_api 和 blade_log_error。角色数据权限类型与 pkg/database 的五级 DataScope 对齐；菜单按钮的 action 同时供前端按钮显隐和网关写权限校验使用。

岗位 blade_post 在同一租户内要求 post_code 唯一，并可通过 blade_user.post_id 关联到用户。行政区划 blade_region 是全局字典表（豁免租户过滤），以 code/parent_code/ancestors/region_level 维护国家、省、市、区县多级树，支持树形懒加载和增删改。用户导出/导入由网关调用 system 的 ListUsers/SaveUser 完成，逐行执行校验并自动应用租户 account.initPassword 参数。

### 4.4 services/desk

desk 服务 HTTP 默认 8890、gRPC 9003，负责 blade_notice 通知公告 CRUD。公告提交后通过 MQ 发布领域事件，网关订阅并按租户向 SSE 客户端发送 notice.published。同一事件不能跨租户投递，消费者应从消息信封恢复 TenantID 后再调用 BroadcastToTenant。

### 4.5 services/resource

resource 服务 HTTP 默认 8891、gRPC 9004，负责 blade_attach 附件元数据与 blade_oss 多租户动态 OSS 配置。上传时按 `<tenant_id>/<YYYYMMDD>/<snowflake_id>_<filename>` 生成对象 Key 并落库原始文件名、大小、扩展名和访问链接；blade_oss 支持按租户配置 MinIO/S3/Local 端点，secret_key 以 AES-256-GCM 透明加密存储、查询响应统一脱敏为 ******。网关在未连接 ResourceClient 时会自动回退到 pkg/oss 本地 Provider。

### 4.6 services/ai、services/commerce 与 services/vpn

- **services/ai**（HTTP 8892 / gRPC 9005）：AI 提示词草稿、变量预览、普通/自动发布、不可变快照、停用与回滚；经 `BusinessAuthorizer` 调用 System `ResolveBusinessAccess` / `GetUser` 实时鉴权与注入 DataScope。
- **services/commerce**（HTTP 8893 / gRPC 9006）：自营单店积分商城，覆盖商品/SKU、积分账户/账本、加密卡密、现金充值（支付宝、微信、通联、易支付 V1/V2）、退款审核、原路退款、对账与履约协调。
- **services/vpn**（HTTP 8894 / gRPC 9007）：实现 `FulfillmentService` 面向商城提供履约交付与直接续期，并承载受控 VPN 面板管理、套餐目录与订阅生命周期操作。

---

## 5. 生产部署、运维与工程规范

### 5.1 Docker 构建

根目录 Dockerfile 使用多阶段构建，SERVICE_NAME 决定编译哪个目标（支持 8 个微服务以及 `migrate`、`rpc-bootstrap`、`nacos-publish`）：

~~~bash
docker build --build-arg SERVICE_NAME=gateway       -t go-blade/service-gateway:latest .
docker build --build-arg SERVICE_NAME=auth          -t go-blade/service-auth:latest .
docker build --build-arg SERVICE_NAME=system        -t go-blade/service-system:latest .
docker build --build-arg SERVICE_NAME=desk          -t go-blade/service-desk:latest .
docker build --build-arg SERVICE_NAME=resource      -t go-blade/service-resource:latest .
docker build --build-arg SERVICE_NAME=ai            -t go-blade/service-ai:latest .
docker build --build-arg SERVICE_NAME=commerce      -t go-blade/service-commerce:latest .
docker build --build-arg SERVICE_NAME=vpn           -t go-blade/service-vpn:latest .
docker build --build-arg SERVICE_NAME=migrate       -t go-blade/blade-migrate:latest .
docker build --build-arg SERVICE_NAME=rpc-bootstrap -t go-blade/rpc-bootstrap:latest .
~~~

微服务镜像通过 `/app/server -f /app/bootstrap/<service>.yaml` 启动，业务配置从 Nacos 加载。生产镜像使用不可变标签；开发 YAML 不打入生产镜像。

### 5.2 Kubernetes

~~~powershell
pwsh -File deploy/k8s/apply.ps1 -Profile prod -ImageTag v1.2.3 -NacosHost blade-nacos.go-blade.svc.cluster.local
kubectl -n go-blade get pods,svc,hpa
~~~

脚本先等待迁移 Job 成功并运行 `rpc-bootstrap` Job 同步 Hydra 客户端与 Nacos `BLADE_RPC` 分组，再更新各微服务 Deployment/Service 与 HPA 并等待服务就绪。Liveness 使用 `/healthz/live`，Readiness 使用 `/healthz/ready`。发布所需镜像、Nacos DataID、证书与密钥见 [部署与运维指南](../../deploy/README.md#6-kubernetes-生产集群部署)。

### 5.3 数据库初始化和迁移

正式新库和升级库都由同一迁移入口（`scripts/cmd/migrate`）执行 `deploy/sql/postgresql/migrations/`，以 `blade_schema_migrations` 和 SHA-256 校验和记录历史。服务不在启动或处理请求时执行 DDL；离线开发种子不能作为正式库的历史基线。全库严禁数据库外键、业务 `CHECK` 约束、触发器/存储过程与 `GENERATED STORED` 衍生列（见 `AGENTS.md §3.5.5`）。

生产环境至少修改：PostgreSQL 运维与运行口令、Redis 密码/TLS、Nacos 账号和 Namespace、Hydra DSN/系统密钥、JWT 访问令牌签名密钥、CSRF 密钥、加密主密钥、MinIO/S3 凭证、Kafka ACL 和 OTLP 认证。

### 5.4 质量红线

提交前运行：

~~~powershell
.\scripts\check.ps1
~~~

必须满足：

1. gofmt -l 无输出，所有模块 go vet ./... 和 go test -v ./... 通过；
2. 业务函数首参数为 context.Context，并向下游传递；
3. 每个包有包级注释，每个导出标识符有以名称开头的完整中文 Godoc 注释；
4. pkg/ 或核心服务的修改配套单元测试，涉及并发、租户、权限、重试、加密或降级时补充失败路径测试；
5. 不在日志、响应和审计中输出密码、密钥、Token、验证码或原始内部堆栈；
6. 新增 RPC 先修改 api/proto，再生成代码和实现服务；
7. 任何跨服务数据访问都通过契约 RPC 或消息，不直接引用其他服务的 internal 包。

---

## 6. 常见问题

### Q1：没有 Redis 能否启动？

可以。缓存、锁、限流、MQ、雪花节点和事件总线支持内存回退，但它们只在当前进程有效。多副本部署或需要可靠消息时必须修复 Redis/消息队列连接，而不是长期依赖回退。

### Q2：live 正常但 ready 返回 503 是什么原因？

存活探针只表示进程存在；就绪探针会执行已注册的依赖检查。查看服务日志和依赖连接配置，重点检查 PostgreSQL、Redis、Nacos 地址、账号、TLS 和容器网络。

### Q3：为什么前端收到的 ID 是字符串？

雪花 ID 可能超过 JavaScript 安全整数上限。snowflake.ID 故意序列化为字符串，前端状态、路由参数和请求体都应保持字符串。

### Q4：gRPC 返回业务错误后网关变成 500？

服务端必须返回 xerr.ToGrpcError(err)，不要直接返回普通 fmt.Errorf；网关必须使用 response.ResultResponse。普通未知错误会被安全映射为 500。

### Q5：Refresh Token 第二次使用失败是否是异常？

不是。刷新采用 Redis Lua 单次消费轮换，第一次成功后旧 Refresh Token 会失效，用旧值重放应返回未授权或 Token 无效。

### Q6：多租户查询返回了其他租户数据怎么办？

确认请求头拼写为 Blade-Tenant-Id，服务没有用 context.Background() 丢失原上下文，模型包含 tenant_id，GORM 使用 InitGorm 并挂载了 TenantPlugin。跨租户管理表必须明确豁免并增加权限控制。

### Q7：Kubernetes Pod 一直重启或被标记为不就绪？

先检查 Deployment 端口和 YAML 端口是否一致。仓库本地配置与 K8s 示例端口不同，若未覆盖配置，探针会访问错误端口。再检查 ConfigMap 中依赖地址和服务日志。

### Q8：审计日志没有落库怎么办？

先确认网关已启用 AuditMiddleware，MQ broker 已初始化，blade.audit.api 消费者正在运行；然后检查 blade_mq_outbox、死信主题和 blade_log_api。审计是异步链路，查询时要允许短暂延迟，并监控失败重试次数。


RBAC 的实时身份校验、角色分配限制、新增读取权限和升级步骤见 [RBAC 安全优化说明](../rbac-hardening.md)。
