# go-blade 部署与运维指南

本文档全面梳理 `go-blade` 的部署模式、环境准备、配置体系、容器编排、Kubernetes 生产部署与运维巡检方案。

---

## 1. 部署架构概览

`go-blade` 支持三种典型部署形态，可根据业务规模与演进阶段选用：

```
                    ┌───────────────────────────┐
                    │  Saber 前端 SPA (端口 2888) │
                    └─────────────┬─────────────┘
                                  │ HTTP / JSON
                                  ▼
                    ┌───────────────────────────┐
                    │  Gateway 网关 (端口 8080)   │
                    └─────────────┬─────────────┘
                                  │ gRPC (透传 Claims / Tenant / Trace)
  ┌──────────┬──────────┬─────────┼─────────┬──────────┬──────────┬──────────┬──────────┐
  ▼          ▼          ▼         ▼         ▼          ▼          ▼          ▼          ▼
┌──────┐ ┌────────┐ ┌──────┐ ┌────────┐ ┌──────┐ ┌──────────┐ ┌──────┐ ┌──────────┐ ┌────────┐
│ Auth │ │ System │ │ Desk │ │Resource│ │  AI  │ │ Commerce │ │ VPN  │ │  Hydra   │ │ Nacos  │
│8888/ │ │8889/   │ │8890/ │ │8891/   │ │8892/ │ │8893/     │ │8894/ │ │4444/4445 │ │8848/   │
│9001  │ │9002    │ │9003  │ │9004    │ │9005  │ │9006      │ │9007  │ │(OAuth2)  │ │9848    │
└──┬───┘ └───┬────┘ └──┬───┘ └───┬────┘ └──┬───┘ └────┬─────┘ └──┬───┘ └────┬─────┘ └───┬────┘
   │         │         │         │         │          │          │          │           │
───┴─────────┴─────────┴─────────┴─────────┴──────────┴──────────┴──────────┴───────────┴──────
中间件与存储支撑：
- PostgreSQL 18（业务库 `blade` 与 Nacos 配置库 `blade_nacos`）
- Redis 7.0 (可选，提供跨实例共享缓存、分布式锁、令牌黑名单、限流与 Redis Stream MQ)
- Nacos 3.2.2（正式部署必需，提供配置中心、服务注册发现与 `BLADE_RPC` 安全配置组）
- Apache Kafka / KRaft (可选，需通过 `pkg/mq.RegisterDriver` 注册外部驱动后使用)
- MinIO / S3 (可选，对象存储)
- Jaeger & Prometheus & Grafana (可选，全链路追踪与可观测大盘)
```

### 1.1 部署形态对比

| 部署形态 | 适用场景 | 依赖中间件 | 启动方式 |
| --- | --- | --- | --- |
| **极简全容器模式 (Minimal)** | 本地快速体验、功能验证、资源受限环境 | PostgreSQL 与 Nacos | `docker-compose/minimal.yml` |
| **全栈中间件联调模式** | 本地或集成环境全量中间件联调、性能压测 | PostgreSQL + Redis + Nacos + Kafka + MinIO + Jaeger + Prometheus + Grafana | `docker-compose/docker-compose.yml` |
| **Kubernetes 生产集群模式** | 生产高可用、弹性伸缩、灰度发布 | PostgreSQL、Nacos 及明确启用的其他依赖 | `deploy/k8s/apply.ps1` |

---

## 2. 端口与网络映射约定

所有服务的默认端口在代码、配置 (`etc/*.yaml`)、Dockerfile 与 K8s 清单中均严格统一：

| 服务名称 | 进程角色 | HTTP / 探针端口 | gRPC 监听端口 | 关键对外端点 |
| :--- | :--- | :--- | :--- | :--- |
| **service-gateway** | 统一 API 网关 | 8080 / 9091 (Metrics) | - | HTTP 统一接入、内网 `/healthz/*`；`dev`/`test` 另含 `:8080/metrics` 与 `/openapi.yaml`，`prod` 监控指标收敛至内网 `:9091/metrics` |
| **service-auth** | 认证鉴权中心 | 8888 | 9001 | `/healthz/*`、`/metrics`、AuthServer gRPC |
| **service-system** | 系统管理与 RBAC | 8889 | 9002 | `/healthz/*`、`/metrics`、SystemServer gRPC |
| **service-desk** | 工作台与通知公告 | 8890 | 9003 | `/healthz/*`、`/metrics`、DeskServer gRPC |
| **service-resource** | 资源与对象存储 | 8891 | 9004 | `/healthz/*`、`/metrics`、ResourceServer gRPC |
| **service-ai** | AI 提示词与智能服务 | 8892 | 9005 | `/healthz/*`、`/metrics`、AIServer gRPC |
| **service-commerce** | 积分商城 | 8893 | 9006 | `/healthz/*`、`/metrics`、Commerce gRPC |
| **service-vpn** | 可选的 VPN 面板状态 | 8894 | 9007 | `/healthz/*`、`/metrics`、VPN gRPC |
| **Ory Hydra** | OAuth 2.1 / OIDC | 4444 (Public) | - | 4445 (Admin, 仅限内网/本机) |

---

## 3. 极简容器化一键部署 (Minimal Mode)

本地演示由 Compose 单次 `up` 启动 PostgreSQL、Ory Hydra、Nacos（开启鉴权）、`nacos-publish`、`rpc-bootstrap` 及全部 8 个业务微服务（`system`、`resource`、`auth`、`desk`、`ai`、`commerce`、`vpn`、`gateway`）。初始化任务发布缺失的 Profile 后缀 Nacos 配置并幂等同步 Hydra 机器客户端与 `BLADE_RPC` 分组，后续重跑保留已发布配置与在线密钥。

### 3.1 启动方式

在工程根目录下执行：

```bash
docker compose -p blade-minimal -f deploy/docker-compose/minimal.yml up --build -d --wait
```

### 3.2 运行机制
1. **自动就绪依赖**：PostgreSQL 就绪后，初始化容器应用版本化迁移、开发种子和运行权限，业务服务随后启动。
2. **健康检查编排**：各业务服务通过 Healthcheck 检测就绪端点 (`/healthz/ready`)，保证网关在所有底层微服务均处于 Healthy 状态后对外提供服务。
3. **内存回退保障**：在未配置 Redis 与 MQ 的情况下，底座组件 (`pkg/cache`, `pkg/lock`, `pkg/ratelimit`, `pkg/snowflake`) 自动安全降级为进程内并发安全实现。
4. **服务验证**：
   ```bash
   curl -i http://localhost:8080/healthz/ready
   # 预期返回 HTTP 200 OK
   ```

### 3.3 停止与清理

```bash
# 停止容器
docker compose -p blade-minimal -f deploy/docker-compose/minimal.yml down

# 停止并彻底清理数据卷
docker compose -p blade-minimal -f deploy/docker-compose/minimal.yml down -v
```

最小模式默认将 PostgreSQL 绑定在本机 `5432`，使用 `BLADE_POSTGRES_PORT` 可以调整。Compose 需要支持 `include`。

### 3.4 内网 RPC 单轨默认化、prod TLS 回归与单域名入口

- **默认 `dev` 单次启动**：`deploy/docker-compose/minimal.yml` 已内置 `hydra`、`nacos`（开启鉴权）、`nacos-publish` 与前置一次性 `rpc-bootstrap`，单次 `up` 即可拉起全部 8 个微服务并启用真实 Hydra 机器 JWT 鉴权（`dev` Profile 下无需挂载任何本地 PKI 证书）。
- **`prod` 全链路 TLS 回归**：追加 `rpc-tls.override.yml` 并提供外部 PKI 目录与生产 `BLADE_CSRF_SECRET`，由 `rpc-bootstrap` 一次性发布至 HTTPS Nacos `BLADE_RPC` 分组，全部 8 个业务容器从内存加载 TLS 证书私钥与机器凭据。 [完整部署与回退步骤](../docs/rpc-oauth2.md)
- **单域名同源入口模板**：见 [nginx-single-domain.conf](ingress/nginx-single-domain.conf)、[nginx-single-domain-https.conf](ingress/nginx-single-domain-https.conf) 与 [05-ingress.yaml](k8s/05-ingress.yaml)。入口层仅转发 `/api/blade-*` 业务路径，对 `/api/metrics`、`/api/openapi.yaml`、`/api/healthz/*`、`/api/ping` 返回 `404`；后端 `service-gateway` 及 7 个微服务禁止暴露公网端口。

---

## 4. 全栈中间件部署 (Docker Compose)

适合需要联调 Redis 共享状态、Nacos 配置热更新、Kafka 异步事件、MinIO 对象存储及 Grafana 监控大盘的环境。

### 4.1 启动全栈基础中间件

在本机环境注入 `BLADE_NACOS_PG_PASSWORD`、`BLADE_NACOS_AUTH_TOKEN`、`BLADE_NACOS_IDENTITY_KEY` 和 `BLADE_NACOS_IDENTITY_VALUE`。Compose 从空 PostgreSQL 初始化业务库和独立的 `blade_nacos` 配置库。Hydra 可以按 §4.3 单独启动。

```bash
docker compose -p blade-full-pg -f deploy/docker-compose/docker-compose.yml up --build -d
docker compose -p blade-full-pg -f deploy/docker-compose/docker-compose.yml wait postgres-seed
```

### 4.2 中间件控制台与端点列表

| 中间件 | 容器内服务端口 | 宿主机映射端口 | 默认访问入口 / 凭证 |
| :--- | :--- | :--- | :--- |
| **PostgreSQL 18** | 5432 | 5432 | 默认业务库 `blade`，Nacos 使用 `blade_nacos` |
| **Redis 7.0** | 6379 | 6379 | 无密码 (默认)，可根据需要设置 `requirepass` |
| **Nacos 3.2.2** | 8848, 9848, 8080 | 18848, 19848, 18880 | 控制台 `http://127.0.0.1:18880/` |
| **MinIO** | 9000, 9001 | 9000, 9001 | API 9000，Console `http://localhost:9001` (`minioadmin/minioadmin`) |
| **Kafka 3.8 (KRaft)** | 9092 | 9092 | `127.0.0.1:9092` (免 ZooKeeper 架构) |
| **Jaeger** | 16686, 4318 | 16686, 4318 | UI `http://localhost:16686`，OTLP HTTP `4318` |
| **Prometheus** | 9090 | 9090 | UI `http://localhost:9090` |
| **Grafana** | 3000 | 3000 | UI `http://localhost:3000` (`admin/admin`)，已自动预装监控大盘 |

### 4.3 (可选) 启动 Ory Hydra OIDC 服务

若需要使用 OAuth 2.1 / OIDC 授权码与 PKCE 认证流程：

```bash
docker compose -f deploy/docker-compose/docker-compose.hydra.yaml up -d
```

---

## 5. 容器镜像构建规范

项目采用统一云原生多阶段构建 Dockerfile (`Dockerfile`)，支持构建全部 8 个微服务、全库迁移与内网 RPC 前置初始化镜像：

```bash
# 构建网关镜像
docker build --build-arg SERVICE_NAME=gateway -t go-blade/service-gateway:latest .

# 构建认证中心镜像
docker build --build-arg SERVICE_NAME=auth -t go-blade/service-auth:latest .

# 构建系统管理服务镜像
docker build --build-arg SERVICE_NAME=system -t go-blade/service-system:latest .

# 构建工作台服务镜像
docker build --build-arg SERVICE_NAME=desk -t go-blade/service-desk:latest .

# 构建资源与附件服务镜像
docker build --build-arg SERVICE_NAME=resource -t go-blade/service-resource:latest .

# 构建 AI、积分商城与 VPN 服务镜像
docker build --build-arg SERVICE_NAME=ai -t go-blade/service-ai:latest .
docker build --build-arg SERVICE_NAME=commerce -t go-blade/service-commerce:latest .
docker build --build-arg SERVICE_NAME=vpn -t go-blade/service-vpn:latest .

# 构建全库迁移与内网 RPC 幂等初始化镜像
docker build --build-arg SERVICE_NAME=migrate -t go-blade/blade-migrate:latest .
docker build --build-arg SERVICE_NAME=rpc-bootstrap -t go-blade/rpc-bootstrap:latest .
```

---

## 6. Kubernetes 生产集群部署

### 6.1 发布准备

- 发布同一不可变标签的 `go-blade/blade-migrate`、`go-blade/rpc-bootstrap` 和各 `go-blade/service-<service>` 镜像。生产镜像不打包开发配置。
- 在目标 Nacos 命名空间和分组中通过 `publish-nacos -dir deploy/nacos -env prod` 合成发布零密钥三层配置（`base/blade-common.yaml` → `overlays/prod/blade-common.yaml` → 各服务 `base/` + 可选 `overlays/prod/` 合并生成 `<service>-api-prod.yaml`，第 1 层统一声明 `RPCSecurityGroup: BLADE_RPC` 与 `DB.Driver: postgres`）。确认 Pod 能访问 Nacos 主端口及客户端 gRPC 端口（默认 `8848` 和 `9848`），非 `dev` 环境远程 Nacos 必须使用 HTTPS。各注册入口监听 Pod IP 或通配地址，由部署清单自动注入 `NACOS_INSTANCE_IP` 并注册实际 Pod IP。内部 RPC Target 使用 `nacos:///service-<name>`。
- 在 `go-blade` 命名空间准备 `blade-migration`（`BLADE_MIGRATION_DSN`）、`blade-nacos-auth`（`NACOS_USERNAME`、`NACOS_PASSWORD`）、`blade-hydra-runtime`、`blade-rpc-bootstrap-secret`（`BLADE_RPC_BOOTSTRAP_SEED`）、`blade-rpc-pki` 以及各服务的 `service-<service>-runtime` Secret（数据库服务含 `BLADE_DB_DSN`，网关含 `BLADE_CSRF_SECRET`）。Nacos 合并后的 `DB.Driver` 必须为 `postgres`，运行账号按服务职责授予 DML，建表和迁移历史权限交给迁移账号。 [PostgreSQL 迁移入口](../docs/database/postgresql-baseline.md#初始化与验收入口) · [Nacos 配置](nacos/README.md) · [内网 RPC OAuth2 与 TLS](../docs/rpc-oauth2.md)
- 商城使用 `service-commerce-keyring` Secret，挂载 `/app/keyring` 并配置 `CardKeyringFile`，已有环境沿用现有密钥。Gateway 和 Commerce 配置同一经营租户，Gateway 通过 `Upstreams.Commerce` 连接商城。配置和发布顺序见[商城 RPC 说明](../docs/database/commerce-rpc.md)。
- VPN 通过 `-EnableVPN` 单独开启。凭据、静态和 Nacos 寻址以及可选双向 TLS 见 [VPN 面板状态接入](../docs/vpn-panel.md)。

### 6.2 单次发布

在仓库根目录确认 `kubectl` 指向目标集群后执行（替换命名空间 ID、标签和 Nacos 地址）：

```powershell
pwsh -File deploy/k8s/apply.ps1 -Profile prod -ImageTag v1.2.3 -NacosHost blade-nacos.go-blade.svc.cluster.local -ApplyIngress
```

脚本依次等待迁移 Job 成功、应用版本化引导 ConfigMap（`Profile` 与 `NamespaceID`）、部署 `hydra` 与 `hydra-rpc`、运行前置一次性 `rpc-bootstrap` Job 同步 Hydra 客户端与 Nacos `BLADE_RPC` 分组，再应用业务 Deployment/Service 与 HPA 并等待各服务就绪（可选应用 `05-ingress.yaml` 单域名 HTTPS Ingress）。各 Pod 共用 `/app/bootstrap/nacos.yaml`，由服务逻辑名与 `Profile` 推导专属配置集。

---

## 7. 数据库初始化与平滑迁移 (Schema Migration)

当前部署从 `deploy/sql/postgresql/migrations/` 应用待执行的 PostgreSQL 迁移，通过事务级锁和 SHA-256 校验保护迁移历史。业务进程使用独立运行账号。

升级前备份。已有业务表但没有有效迁移历史时，迁移器会拒绝执行；先审计结构和历史，不能自动标记版本，也不能重新导入快照。开发种子脚本位于 `deploy/sql/postgresql/seed/development.sql`（仅用于本地/测试初始化，生产管理员和业务种子按环境单独初始化，不导入演示账户）。Job 失败时先检查 `kubectl -n go-blade logs job/<job-name>`，再依据实际结构推进恢复（见[商城部分 DDL 恢复说明](../docs/database/commerce-points-foundation.md)）。

本地需要走同一迁移入口时，从仓库根目录运行 `go run ./scripts/cmd/migrate`，用安全环境注入 `BLADE_MIGRATION_DSN`；不要将密码写到命令参数。

运行 `go run ./scripts/integration.go --acceptance` 验证 PostgreSQL 部署。支持 `--minimal` 仅依赖数据库，也支持默认启用 Redis 和 MQ。依赖、迁移、启动、业务和停机日志分别写入 `dist/integration/` 下的独立批次。存量转换与发布停写流程见[迁移演练手册](../docs/database/postgresql-cutover.md)。

---

## 8. 生产运维、高可用与健康监测

### 8.1 存活、就绪探针与生产验收 (Probes)
- **Liveness 探针**：`GET /healthz/live`（HTTP 200 表示服务进程处于存活状态）。
- **Readiness 探针**：`GET /healthz/ready`（深度联动内部核心依赖，例如 PostgreSQL、Redis 等 Ping 检查；任一关键依赖异常时返回 HTTP 503，K8s 将自动切断该 Pod 的路由流量，防止产生请求黑洞）。
- **生产内网探活、指标核验与公网负向验收**：生产环境仅在容器/集群内网探活与采集指标，公网入口仅放行 `/api/blade-*` 与边缘 `/healthz`：
  ```bash
  # 内网容器/Pod 就绪与 Prometheus 独立监控端口 (:9091) 核验
  wget -qO- http://127.0.0.1:8080/healthz/ready
  wget -qO- http://127.0.0.1:9091/metrics | head -n 20

  # 公网安全负向验收：基础设施端点必须全部返回 HTTP 404
  for p in /api/metrics /api/openapi.yaml /api/healthz/ready /api/ping; do
    code=$(curl -s -o /dev/null -w "%{http_code}" "https://<你的域名>${p}")
    echo "${p} -> ${code}"
    test "$code" = "404"
  done
  ```

### 8.2 优雅停机编排 (Graceful Shutdown)
在收到 `SIGTERM` 信号时，`pkg/lifecycle` 会按照预定阶段编排平滑退出：
1. **流量摘除**：就绪探针立即切断，通知负载均衡摘除当前实例。
2. **连接关闭**：等待存量 HTTP/gRPC 连接在宽限期内完成处理。
3. **异步消费与任务排空**：停止定时任务调度器，等待事件总线和 MQ 消费者排空正在处理的消息。
4. **观测刷新**：将暂存在缓冲区的 OpenTelemetry Span 与 Prometheus 指标刷盘上报。
5. **基础设施断开**：最后关闭 Redis 连接池与数据库连接池。

### 8.3 生产环境安全检查清单

上线前必须核验以下安全防护配置：
- [ ] 修改 PostgreSQL 默认运维账号与业务运行账号口令（`BLADE_DB_DSN`、`BLADE_MIGRATION_DSN`、`BLADE_NACOS_PG_PASSWORD`），并开启传输加密；
- [ ] 启用 Redis 鉴权密码 (`requirepass`)，必要时开启 TLS；
- [ ] 更改 JWT 访问令牌签名密钥 (`JWT_ACCESS_SECRET`)、CSRF 密钥 (`BLADE_CSRF_SECRET`)、Nacos 认证密钥 (`BLADE_NACOS_AUTH_TOKEN`)、Hydra 系统密钥 (`BLADE_HYDRA_SYSTEM_SECRET`) 与 AES-256 数据加密主密钥 (`BLADE_CRYPTO_MASTER_KEY`)，切勿使用仓库开发默认值；
- [ ] 关闭 Nacos / Swagger / 网关基础设施端点（`/api/metrics`、`/api/openapi.yaml`、`/api/healthz/*`、`/api/ping`）的外网公网暴露，确认网关生产配置 `PublicEndpoints` 三项为 `false` 且仅内网 `:9091/metrics` 开放抓取；
- [ ] 将 Ory Hydra 的 Admin API (4445) 限制在内网受信网段访问；
- [ ] 检查并确保各服务的 CPU / Memory Request 与 Limit 合理配置，防止资源泄露导致节点 OOM。
