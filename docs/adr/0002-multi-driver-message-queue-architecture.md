# ADR 0002: 采用可插拔多驱动消息队列架构（Redis Streams + Memory 默认双模 & RegisterDriver 扩展）

- **状态**: 已采纳 (Accepted)
- **日期**: 2026-10-27
- **决策人**: 架构团队、go-blade 核心维护者

---

## 1. 背景与上下文 (Context)

在 `go-blade` 微服务底座演进过程中，跨微服务的异步解耦与事件驱动存在两大核心场景：
1. **点对点队列削峰消费（Queue / Consumer Group 模式）**：例如 `services/gateway` 采集并脱敏的 API 操作审计日志（`blade.audit.api`），需要异步削峰投递给 `services/system` 集群消费落库，同一条审计记录只能被消费入库一次。
2. **全实例广播消费（Broadcast 模式）**：例如当管理员在 `services/system` 修改角色菜单权限（`GrantRoleMenus`）或用户信息时，需要通过 `"blade.system.rbac.changed"` 事件实时通知所有 `services/gateway` 副本清空本地/二级权限缓存（`PermCache`）。

同时，工程底座面临以下约束：
- **开发与单测轻量性**：`scripts/check.ps1` 要求随时在不依赖重型外部容器的条件下秒级完成全部单元测试。
- **生产级高吞吐与可插拔扩展**：中小规模部署希望直接复用已有的 `Redis 7.0`（零额外中间件运维成本），而大规模高吞吐日志/事件流场景需要无缝切换至 `Apache Kafka`（或未来扩展 `RocketMQ` / `NATS`）。
- **事务最终一致性与延迟投递**：Redis Streams 与 Kafka 均不支持绑定外部关系型数据库（PostgreSQL）的原地两阶段半消息事务，需要通用机制保证业务 DB 写入与消息发送的原子性。

---

## 2. 决策 (Decision)

我们在 `pkg/mq` 中设计并实现 **面向契约的可插拔多驱动消息队列底座**：

1. **统一 `mq.Broker` 契约与驱动注册表 (`RegisterDriver` / `NewBroker`)**：
   - 统一封装 `Publish(ctx, topic, payload, opts...)` 与 `Subscribe(topic, handler, opts...)`。
   - 消息信封 (`mq.Message`) 原生在 Headers 中自动提取并跨进程还原 `TenantID`（多租户标识）、`TraceID` 与 OpenTelemetry W3C `traceparent`。
2. **默认 `Redis Streams + Memory` 双模自适应驱动 (`driver: "auto"` / `"redis"` / `"memory"`)**：
   - 当全局 Redis 已初始化时，采用 Redis Streams（`XADD` / `XGROUP CREATE ... MKSTREAM` / `XREADGROUP` / `XACK`）实现持久化流处理与消费组负载均衡。
   - 当未配置 Redis 或处于轻量单测时，自动无缝降级为进程内并发安全 `MemoryBroker`。
3. **外部驱动扩展契约 (`RegisterDriver` / `DriverKafka`) 与容器编排**：
   - `pkg/mq` 保留 `DriverKafka`（`"kafka"`）常量与 `RegisterDriver(name, factory)` 工厂扩展点；已移除早期无真实客户端的伪内存 `kafka.go` 模拟实现，未注册真实驱动时配置外部驱动名（如 `"kafka"`）会 Fail-Closed 返回 `ErrUnsupportedDriver`。
   - `deploy/docker-compose/docker-compose.yml` 中保留免 ZooKeeper 的 **Apache Kafka 3.8 KRaft 单节点容器**，供后续接入真实 Kafka 客户端驱动时联调使用。
   - 原进程内异步总线 `pkg/event` 已退役，跨服务领域事件载荷收敛于 `api/events/` 并直接复用 `pkg/mq`。
4. **内置消费弹性治理（重试 + `<topic>.dlq` 死信队列）**：
   - 消费端统一由 `ExecuteHandlerWithRetry` 守护，捕获单消费者 Panic，按指数退避执行重试；超过 `MaxRetries` 后自动将消息连同原始 Topic 和错误原因投递至 `<topic>.dlq`。
5. **GORM 本地事务发件箱 (`Transactional Outbox`) 与双模延迟调度 (`WithDelay`)**：
   - 提供 `mq.ExecuteInTx` / `mq.PublishInTx` 将消息写入同库 `blade_mq_outbox` 表，由后台 `OutboxRelay` 结合 `pkg/lock` 分布式锁轮询可靠投递。
   - 提供基于 Redis ZSet（回退内存队列）的 `mq.WithDelay(duration)` 延迟投递支持。

---

## 3. 影响与后果 (Consequences)

- **正面影响**：
  - 业务代码（`services/gateway`、`services/system`、`services/desk`）仅依赖 `pkg/mq.Broker` 接口，切换 `memory` / `redis` / `kafka` 只需修改一行配置。
  - 单元测试无需启动外部 Kafka/RocketMQ 容器即可 100% 验证队列竞争、全节点广播、失败死信、延迟消息与事务发件箱回滚语义。
- **权衡约束**：
  - 早期通过为 `WithBroadcast()` 生成 `<group>-broadcast-<snowflake_id>` 消费组实现广播，在 2026-12-06 生产加固修订中已由无消费组 `XREAD` + `XRevRangeN` 定锚替代，彻底消除服务端孤儿消费组泄漏与历史消息重放。

---

## 4. 修订记录 (2026-12-06): Redis Streams 生产级加固与专业 MQ 演进边界

在不引入新外部 MQ 中间件（保持零 `go.mod` 新增驱动依赖）的前提下，针对多副本生产环境的 Redis Streams 与网关日志链路完成全面加固：

1. **统一通用 Redis 客户端工厂 (`pkg/redis.NewUniversalClient`)**：
   - `InitRedis` 保存规范化连接快照，`SetRedis` 兼容单测实例切换并自动刷新或清空快照。
   - `NewUniversalClient()` 显式支持 `node`（`*goredis.Client`）与 `cluster`（`*goredis.ClusterClient`，兼容逗号分隔多节点及单 Seed 节点避免退化单机路由失败），`TLS: true` 强制 `MinVersion: tls.VersionTLS12`，设置安全读取超时（默认 `30s` 并启用 `ContextTimeoutEnabled: true`）避免误断 `XREAD` / `XREADGROUP BLOCK`，所有错误消息绝不泄露密码。
   - `RedisStreamBroker.resolveRedisClient()` 切换为 `pkgredis.NewUniversalClient()`，并在全局 Redis 实例切换时关闭旧自管客户端、重置消费组/广播定锚状态。

2. **Broadcast 切换为无消费组 `XREAD` + `XRevRangeN` 定锚**：
   - `RedisStreamBroker.Subscribe` 遇到 `WithBroadcast()` 时改走 `consumeBroadcastLoop`，不创建消费组也不调用 `XAck`。
   - `Subscribe` 返回前（若 Redis 已就绪）同步执行 `XRevRangeN(ctx, streamKey, "+", "-", 1)` 捕获当前流尾 ID（流空或不存在取 `"0-0"`），延迟初始化场景在协程首次连上 Redis 时同样定锚，消除孤儿消费组堆积、历史重放风暴与紧邻 `Publish` 竞态丢消息；`MemoryBroker` 与 `fallback` 保留独立内存组扇出语义。

3. **Queue 模式 PEL 崩溃回收、安全条件 `XAck` 与毒丸保护**：
   - `mq.Config` 新增可选治理字段：`PendingIdleTimeout`（默认 `30s`）、`ReclaimInterval`（默认 `5s`）、`ReclaimBatchSize`（默认 `16`）、`MaxDeliveries`（默认 `0`，按 `MaxRetries + 3` 自动推导）。
   - `consumeOutcome` 精确区分可 ACK 终态（Handler 成功，或重试耗尽且禁用 DLQ/DLQ 转发成功）与不可 ACK 终态（停机取消 `ctx.Err() != nil` 或 DLQ `Publish` 失败）；不可 ACK 终态严禁调用 `XAck`。
   - `reclaimPending` 按 `ReclaimInterval` 调用 `XAutoClaim` 认领超时 PEL 消息，并通过 `XPendingExt` 核查累计投递次数，超过 `MaxDeliveries` 的毒丸跳过业务 Handler 直转 `<topic>.dlq` 后再 `XAck`。
   - `Close(ctx)` 先关 `stopFetchCh` 停止拉新，在 `ctx` 预算内等待在途消费与 `XAck` 完成后再按需取消 `consumeCtx`；退出前仅当 `XPendingExt` 确认该 `consumerName` Pending 为 `0` 时才执行 `XGroupDelConsumer`。
   - `services/system` `RegisterErrorLogConsumer` 在 `entry.ID == 0` 时优先解析 `msg.ID`，并通过 `OnConflict{Columns: ["id"], DoNothing: true}` 保障重领幂等落库。

4. **延迟队列先发后删、低基数 MQ 指标与容量截断预警**：
   - `delayScheduler.drainRedisDue` 保持空闲期零分布式锁探测；确认存在到期条目并持锁重查后，先还原 `TenantID`/`TraceID`/`Headers`/原 `messageID`/`occurredAt` 并调用 `Publish`，仅在成功时 `ZREM`；失败递增 `RetryCount` 按指数退避先 `ZADD` 新成员再 `ZREM` 旧成员，超上限（默认 `5` 次）转 `<topic>.dlq` 后 `ZREM`；损坏 JSON 记录脱敏日志并清理。
   - `pkg/metrics` 新增 4 项严格低基数 MQ 指标：`blade_mq_publish_total{service,topic,result}`、`blade_mq_consume_total{service,topic,mode,result}`、`blade_mq_consume_duration_seconds{service,topic,mode}`、`blade_mq_stream_backlog{service,topic,state}`，严禁写入 `msg_id`/`tenant_id`/`trace_id`/`user_id`。
   - 默认 `StreamMaxLen` 上调至 `50000`（生产推荐 `100000`），周期巡检 `XLEN` / `XPENDING` 并上报 `blade_mq_stream_backlog`，当 `XLEN >= StreamMaxLen * 80 / 100` 时按每分钟节流输出不含载荷的脱敏告警日志。

5. **有界异步日志缓冲 (`pkg/logpipeline.AsyncMQRecorder`) 与网关分阶段排空**：
   - `pkg/logpipeline` 新增 `AsyncMQOptions[T]`、`AsyncMQRecorder[T]` 与 `NewAsyncMQRecorder[T]`（默认 `BufferSize: 1024`、`Workers: 2`、`PublishTimeout: 2s`），`auditlog` / `errorlog` 暴露对应封装并 100% 保留同步 `NewMQRecorder`。
   - `Record(ctx, entry)` 拷贝脱离 HTTP 请求取消生命周期的 `TenantID`/`TraceID`/`SpanContext` 后在 `RWMutex` 读锁内非阻塞入队；队满、已关闭或后台 `Publish` 失败/超时立即降级脱敏 `LogRecorder` 并上报 `blade_mq_publish_total`；`services/gateway` 严格按 `PhaseServerStop` → `PhaseBackgroundWorker`（`DrainLogPipelines`）→ `PhaseMessageQueue`（`CloseWithContext`）分阶段停机。

### 4.1 未来演进至独立专业 MQ 的选型与量化触发阈值

当前加固后的 `Redis Streams` 足以支撑中小规模多副本集群。当出现以下 **4 项量化触发信号之一且持续存在** 时，通过 `mq.RegisterDriver` 无侵入切换至独立专业 MQ（业务代码零改动）：

- **选型优先级**：
  - **首选 `NATS + JetStream`**：轻量级、纯 Go 零 CGO 运维极简，原生支持持久化流（WorkQueue / Interest / Limits）与无状态 Core NATS 主题广播扇出，天然契合本工程 `Queue` + `Broadcast` 双语义。
  - **备选 `Apache Kafka + franz-go`（`github.com/twmb/franz-go`）**：当组织已有托管 Kafka 集群或需要多日冷热分层回溯、海量日志数仓集成时，注册 `DriverKafka`（`"kafka"`）驱动对接。
- **4 项量化触发信号**：
  1. **持续吞吐与延迟阈值**：核心事件总线持续吞吐 `> 20,000 msg/s`，或因 Redis 单线程主循环竞争缓存/锁导致发布/消费 P99 延迟持续 `> 20ms`。
  2. **留存周期与内存容量阈值**：业务明确要求事件流可回溯留存 `> 24 小时`，或 Streams 积压内存占用持续超过共享 Redis 实例可用内存 `30%`（频繁触及 `StreamMaxLen` 80% 截断告警）。
  3. **多消费组与高并发分片阈值**：单 Topic 下挂超过 `5` 个独立异构下游消费组需要长期按各自进度独立回溯，或需要基于分区键（Partition Key）水平扩展百级以上并发消费分片。
  4. **故障域与资源强隔离诉求**：生产 SLA 要求异步事件总线与在线缓存、分布式锁、验证码及 Token 黑名单彻底物理隔离，避免缓存驱逐或实例重启波及消息投递。
- **演进架构边界**：
  - 核心高频强事务业务状态机（`commerce` 充值入账/查单/退款/履约、`vpn` 订阅与流量切换）与周期调度继续保留在 **PostgreSQL `FOR UPDATE SKIP LOCKED` + `River`**（`river_auth`、`river_commerce`、`river_system`、`river_desk`）及 `Transactional Outbox` 中，不将数据库事务一致性职责转移给外部 MQ。
