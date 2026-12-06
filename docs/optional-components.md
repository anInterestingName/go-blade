# 按需启用基础能力

首批业务默认使用本地 YAML、静态 gRPC 地址和 MySQL。Redis、MQ、Nacos、Hydra、对象存储服务与追踪收集器均按能力选择，不要求全部启动。

## 依赖清单与关闭行为

| 能力 | 最小模式 | 启用扩展后的行为 |
| --- | --- | --- |
| 核心业务持久化 | MySQL 必需；数据库不可用时就绪失败 | 保持数据库依赖 |
| 配置与服务发现 | 本地 YAML / 环境变量、静态 gRPC 地址 | 配置 Nacos 后拉取配置、注册与监听 |
| 缓存、限流、验证码、Token 状态 | 本进程实现 | Redis 提供跨实例共享状态 |
| 领域事件 | MQ 关闭，不创建 Broker / 消费者 / Relay，不新增 Outbox 记录 | Broker + Outbox 投递 |
| 网关权限校验 | 每次请求通过 System RPC 查询权限，不缓存权限结果 | MQ 广播失效权限缓存 |
| 审计与异常日志 | 内存保留近期条目，同时写 logx；数据库日志列表不收录这些本地条目 | MQ 投递至 System 持久化 |
| 公告 | Desk 的保存与查询可独立使用；实时 SSE 返回统一失败响应 code=503 | MQ 广播 + 网关 SSE |
| 文件存储 | Resource 使用 local；未启动 Resource 时相关接口返回不可用 | 显式配置 MinIO / S3 |
| 追踪 | Endpoint 为空，仅生成本地 TraceID，不启动导出器 | 配置 Endpoint 后向收集器上报 |
| Metrics | 本地指标端点，无 Prometheus 服务依赖 | 外部 Prometheus 主动抓取 |
| 定时任务与分布式锁 | 周期后台任务基于 PostgreSQL 原生 River（`river_auth` / `river_commerce` / `river_system` / `river_desk`）运行，无需 Redis 即可实现多副本自动选主、防重入队与失败重试；通用 `pkg/lock` 互斥锁与兼容内存 `Scheduler` 仅限单进程范围 | 需要跨副本共享 `pkg/lock` 互斥锁（如 `OutboxRelay` 转发互斥）时配置共享 Redis |

## 配置规则

```yaml
Redis:
  Enabled: false
MQ:
  Enabled: false
```

关闭开关优先于保留的 Host、Driver 等配置。MQ 关闭时不会调用驱动工厂，即便 Driver 不存在也不影响启动。直接调用 `mq.NewBroker` 创建关闭的 MQ 会返回 `mq.ErrDisabled`；启动装配使用 `mq.NewOptionalBroker`，关闭时返回 nil。

启用 Redis Streams：各个参与发布和消费的进程都应配置同一 Redis（支持 `Type: node` 与 `Type: cluster` 逗号多地址/单 Seed，以及 `TLS: true` 强制 TLS 1.2+），并显式启用 MQ。

```yaml
Redis:
  Enabled: true
  Host: 127.0.0.1:6379
  Type: node
  TLS: false
MQ:
  Enabled: true
  Driver: redis
  StreamMaxLen: 50000
  PendingIdleTimeout: 30s
  ReclaimInterval: 5s
  ReclaimBatchSize: 16
  MaxDeliveries: 6
```

`WithBroadcast()` 在 Redis Streams 下采用无消费组 `XREAD` + `XRevRangeN` 流尾定锚实现，零消费组元数据残留且不重放历史消息；Queue 模式通过 `XAUTOCLAIM` 定期回收超过 `PendingIdleTimeout` 的崩溃消费者 PEL 消息，并在达到 `MaxDeliveries`（`0` 时按 `MaxRetries+3` 自动推导）后直转 `<topic>.dlq`。网关审计与异常日志使用有界异步缓冲 `AsyncMQRecorder`（默认 `BufferSize: 1024`、`Workers: 2`、`PublishTimeout: 2s`）非阻塞入队，拥塞或异常时降级至本地脱敏 `LogRecorder`，并在停机 `PhaseBackgroundWorker` 阶段优雅排空；当 `XLEN >= StreamMaxLen * 80%` 时按每分钟节流输出脱敏告警日志。

生产环境通过 Nacos 的 `Redis.Enabled`、`MQ.Enabled` 配置；只有显式本地模式支持 `REDIS_ENABLED`、`MQ_ENABLED` 环境变量优先于 YAML。组件开关修改后需重启；已有的白名单、限流热更新保持独立。

MQ 未指定 Enabled 时保持原有驱动选择。Redis 未指定 Enabled 时沿用地址配置。普通本地 YAML 中可关闭 Redis、MQ 和追踪。Nacos 模式下各服务从同一环境的配置集中加载这些开关。

`memory` 仍是显式可选的单进程队列驱动，不能连接独立微服务。`auto` 保留兼容用途；独立进程间通信应使用 `redis`，它在未初始化 Redis 时返回错误，不回退为内存队列。`kafka`（`DriverKafka`）保留驱动注册契约与 KRaft 编排模板，未通过 `mq.RegisterDriver` 注册真实客户端驱动时 Fail-Closed 返回 `mq.ErrUnsupportedDriver`。

## 最小启动

从仓库根目录执行：

```powershell
docker compose -p blade-minimal -f deploy/docker-compose/minimal.yml up --build -d --wait
```

启动 MySQL、Auth、System、Desk、Resource、AI、Gateway，入口为 `http://localhost:8080`，就绪探针为 `/healthz/ready`。首次创建离线演示卷时执行 schema 与 seed；该快照不作为生产版本化迁移的历史基线。

本地最小模式先准备 MySQL，再在相应服务目录执行 `go run ./cmd/api -config-mode local -f etc/<service>.yaml`（替换服务名称）。本地网关配置可用 `UPSTREAM_*_TARGET` 覆盖地址。

资源上传、预签名和内容读取依赖 Resource 上游；未配置时返回明确不可用，不再回退到没有附件元数据的网关本地上传。上传文件内容上限20MB；网关 HTTP 限制包含 multipart 元数据，Resource gRPC 接收限制与之配套。本地资源使用稳定对象引用，展示时申请15分钟对象签名；签名不包含登录 Token。文件删除后旧签名也失效。

本地存储未显式配置 `OSS.SecretKey` 时每个 Provider 生成随机签名密钥，重启后旧签名失效，重新打开公告会申请新链接。多副本使用共享本地卷时须配置一致的签名密钥；S3/MinIO 使用其自身预签名链接。私有资源链接可在有效期内分享，应按短期对象授权管理。

`go run ./scripts/integration.go --minimal` 在隔离 MySQL 上执行统一迁移，再测试六个常规服务及商城普通 RPC 运行等边界；不带 `--minimal` 则增加 Redis 并验证 Streams。两种测试都检查就绪和 SIGTERM 退出，结束后清理本轮容器。

本机 Nacos 示例使用 [共享引导](../deploy/nacos/bootstrap-dev.yaml)。选择扩展模式时，参与同一能力的各服务须使用一致配置，例如事件发布者和消费者都须启用 MQ。

## 运行保证

未启用和启用后故障是两种状态。未启用的依赖不会出现在就绪检查中；启用的 Redis 或已配置 RPC 依赖故障会导致就绪失败，MQ/Redis 初始化错误不再悄悄切换为其他驱动。MQ 关闭前已产生的待发 Outbox 保留不动，重新启用后恢复处理，不补发关闭期间从未生成的事件。

无 Redis 的最小模式中，基于 PostgreSQL 原生 River 的周期后台任务（如会话/邮箱流水清理、支付对账、发件箱与日志留存清理）仍可跨副本自动选主防重；但验证码、刷新令牌消费、吊销黑名单、通用分布式锁（`pkg/lock`）和限流状态都只存在本进程，重启后不保留。扩展 Auth/Gateway 副本前应启用共享 Redis；缓存、锁和安全状态不能一概视为具有相同降级保证。本地日志的持久保留由 logx 文件输出或外部日志采集决定。
