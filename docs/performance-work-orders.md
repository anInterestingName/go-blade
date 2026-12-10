# go-blade 性能优化修复工单规划

## 1. 文档元信息与评估基线

- **基线仓库与分支**：`go-blade` `develop@2307fac`
- **最新数据库迁移基线**：`deploy/sql/postgresql/migrations/000034_vpn_plan_tier_and_lifecycle.up.sql`
- **关联前端工单文档**：`Saber/doc/guide/performance-work-orders.md`（基线 `develop@b5078d65`）
- **规划演进基线**：Wave 1（`PERF-BE-01`~`03`）、Wave 2（`PERF-BE-04A`、`PERF-BE-04`、`PERF-BE-05`、`PERF-BE-06`、`PERF-BE-07`）与 Wave 3（`PERF-BE-08`、`PERF-BE-09`、`PERF-BE-10`，迁移至 `000037`）已全部收口通过验收。
- **核心目标**：系统性解决代码审计发现的高并发锁串行化、鉴权/授权同步 RPC 放大、底座热路径与轮询损耗、PostgreSQL 索引写放大与读失配、大文件多副本缓冲及全表扫描等问题，建立可持续验证的性能回归基线。

### 五大系统性瓶颈摘要

1. **共享热行独占锁串行化**：认证（`blade_tenant`）、资源上传（`blade_oss`）、商城下单/预览/导卡（`blade_commerce_product`/`sku`/`promo_campaign`）、VPN 开通/续费（`blade_vpn_panel`/`plan`）将只读引用校验写成 `FOR UPDATE`，且在锁内夹杂跨服务 gRPC、Redis、bcrypt 与磁盘/DNS I/O，导致整租户并发退化为单线程队列。
2. **全链路鉴权/授权同步 RPC 放大**：网关对每次认证请求同步无缓存调用 `System.GetUser`；后端 `REALTIME_RESOLVE` 串行逐条调用 `ResolveBusinessAccess`；`service-system` 每请求重建 `NewSystemServer` 并重复查询 `currentActor`（单次授权达 10–13 条 SQL）；JWT 验签前重复查 2–3 次 Redis 黑名单。
3. **底座热路径 CPU/分配/轮询开销**：`GormLogger.Trace` 无条件执行 `fc()` 与 24 层栈回溯，且 Go 零值默认与 dev 配置为 `LogLevel="info"`（生产 Nacos 已为 `warn`）；网关契约层零缓存反射 `FieldsOf` 与多趟 JSON/Proto 转换；Redis Streams 空转轮询被硬截断至 `50ms`；`OutboxRelay` 每 `100ms` 轮询且逐行 `UPDATE`。
4. **PostgreSQL 索引写放大与读失配**：全库存在 46 个未被业务查询命中的 `*_padspace` 冗余函数唯一索引（另有 3 个无孪生 `rtrim` 唯一部分索引待无损替换）、13 个低基数单列 `is_deleted` 索引及 2 个 `blade_log_usual` 冗余索引持续放大写 I/O；而密码登录（`rtrim(account)`）、附件下载（缺 `(tenant_id, name)`）、字典（`COLLATE "C"` 失配）、后台 Worker 队列及核心分页/对账查询缺少覆盖或部分索引。
5. **大文件多副本缓冲与无界全表扫描**：资源服务上传/下载与签链对 20 MB 文件多副本堆缓冲及重复哈希；`system`/`commerce`/`vpn` 存在多处无 `LIMIT` 拉全表进内存、串行翻页查用户与重复对账外部通道调用。

---

## 2. 全局红线与执行约束

1. **PostgreSQL 迁移红线**：
   - 严禁修改 `000001`–`000034` 存量迁移原文件及校验和；所有索引清理与补齐必须通过新增 `000035+` 增量迁移脚本完成。
   - 凡涉及 `blade_commerce_*` 表结构或索引变更，必须在真实 PostgreSQL 执行迁移并同步刷新 `services/commerce/internal/schema/postgres_manifest.json`。
   - 严禁删除 `scripts/internal/migrateverify/verify.go` 中 `RequiredLogIndexes` 锁定的 8 个核心日志与清理索引；必须持续满足 `VerifyPostgreSQLArchitectureRedlines`（0 外键、0 业务 `CHECK`、0 触发器、0 `GENERATED STORED` 生成列）。
2. **并发锁与单测方言兼容**：
   - `FOR UPDATE` 降级为 `FOR SHARE` 时必须兼容 SQLite 单测方言（PostgreSQL 输出 `FOR SHARE`，SQLite 降级为空操作），并严格维持“先父后子”锁序防止与管理员 `FOR UPDATE` 写操作死锁。
3. **缓存实时性与安全边界**：
   - 网关与 `service-system` 引入任何 RBAC/用户状态/设置缓存时，必须接入 `RBACChangedEvent` 等 MQ 变更失效与 `singleflight`，确保禁用账号、吊销令牌与精确权限变更的秒级失效安全语义不被削弱。
   - **三层高低搭配分流红线**：
     - **L0（进程内豁免清单，严禁塞入 `pkg/cache`）**：
       1. 不可变元数据/编译产物：`pkg/contract.FieldsOf`、`pkg/crypto.MaskStruct`、`pkg/gateway`（`messageLookupCache`/`responseDescPlanCache`）、`pkg/translation.parsedModels`、`TrustedProxyCIDRs`、4 服务与 `errorLogTable` 的 `HasTable`/`HasColumn`、`pkg/logger.cachedHandler`、AI 不可变版本 ID 对应编译后模板 AST；
       2. 活连接/句柄/密码学对象/请求级备忘录：`pkg/job/river.go` 4 Schema insert-only `river.Client`、`pkg/jwt.JWKSValidator.keys`、支付渠道 `*rsa.PublicKey`/`*rsa.PrivateKey` 与 `httpclient.Client` 池、`resource.tenantProviders`（`oss.Provider`）、`vpn.panelRegistry.cache`（`*marzban.Client`）与 `marzban.cachedToken`、各服务静态 `Keyring`、`pkg/rpc` 请求内 `contractAuthRecord`、`vpn.cancelBackoffTracker`；
       3. 原子状态机与安全计数底座：`pkg/ratelimit`、`pkg/lock`、`pkg/jwt`（黑名单/Refresh 轮换/`MachineTokenSource`）、`pkg/captcha`、`auth.LoginProtector`/`LoginFailureStore`、`system/mail.allowTestSend`。
     - **L2（默认纯 Redis 安全基线：`DisableLocalMemory: true` 且 `LocalL1TTL == 0`）**：账号状态、RBAC 实时鉴权、受管安全开关、设置文档、邮件生效通道、租户可用态、高敏加密数据（VPN 订阅链接）等强制纯 L2，Redis 故障时直接安全降级回源。
     - **L1+L2（Opt-in 有界短 L1 混合模式：`LocalL1TTL > 0`）**：仅限不可变数据（如 `ai:prompt_ver`）或低频变更只读参考数据（如 `dict`、`region_tree`、`platform_menus`、`public_site`；`gateway:perm` 仅在压测证明 Redis 成为瓶颈后按需启用 2–5s 短 L1 + `RBACChangedEvent` 广播清本地）；强制满足 `LocalL1TTL <= DefaultTTL`、配置 `MaxLocalEntries` 容量封顶与 `Clone` 防污染，且启用 `EncryptedCodec` 时默认禁止 L1。
   - **统一键规范、零 `SCAN` 与 `EVALSHA` 红线**：
     - 统一键格式为 `blade:<service>:<domain>:{<hashtag>}:<key>`（仅 `<hashtag>` 加 `{}`，严禁给 `<service>`/`<domain>` 套 `{}` 引发 Cluster 单 Slot 倾斜）；
     - 租户/全局批量失效统一走 O(1) Epoch 键，彻底淘汰 `DeleteByPrefix` `SCAN`；
     - 慢回填保护统一使用 100% 静态 `KEYS[]`、同 `{hashtag}` Slot 的预编译 `*zeroredis.Script`（`ScriptRunCtx` `EVALSHA`），负缓存写入同样受写栅栏保护；
     - 客户端栈继续基于现有 `*zeroredis.Redis` + `github.com/redis/go-redis/v9`，本阶段不引入 `rueidis` 等第二套 Redis 客户端。
4. **统一验收门禁**：
   - 每张工单完成后必须针对受影响模块执行：`.\scripts\check.ps1 -Target <module>`（关键并发/底座改动附加 `-Race`），确保 `gofmt`、`go vet`、`go test`、契约一致性门禁、`check-logging` 及 `check-arch` 全绿；涉及 SQL 迁移的工单须在真实 PostgreSQL 上通过 `scripts/cmd/migrate` 验证。

---

## 3. 总排期与进度追踪看板

### 3.1 后端工单总览（`PERF-BE-01` ~ `PERF-BE-10`，含 `PERF-BE-04A`）

| 波次 | 工单 ID | 涉及模块/范围 | 优先级 | 前置依赖 | 状态 | 核心目标 |
| :--- | :--- | :--- | :---: | :---: | :---: | :--- |
| **Wave 1**<br>止血与速赢 | `PERF-BE-01` | `pkg`（`database`/`jwt`/`logger`/`mq`） | P0 | 无 | [x] | 消除每 SQL 栈回溯、JWT 3× Redis 放大、MQ 50ms 空转与 Outbox 逐行更新 |
| | `PERF-BE-02` | `services/auth,resource,commerce,vpn` | P0 | 无 | [x] | 解除共享热行 `FOR UPDATE` 串行锁死，移出锁内 gRPC/bcrypt/DNS I/O |
| | `PERF-BE-03` | `services/commerce,vpn,auth,system,desk` | P0 | 无 | [x] | 消除履约 100× PG 子事务、VPN 取消死循环与热路径 `HasTable`/`HasColumn` |
| **Wave 2**<br>热路径治本 | `PERF-BE-04A` | `pkg`（`cache`/`metrics`） | P0 | `BE-01` | [x] | Package 3：通用缓存底座升级（纯 L2 安全基线 + Opt-in 短 L1+L2、HashTag、O(1) Epoch、EVALSHA 双模写栅栏、负缓存/抖动/短超时/重试、EncryptedCodec、4 项统一指标与有界 LRU 封顶） |
| | `PERF-BE-04` | `services/gateway,system`, `pkg/rpc`, `api` | P0 | `BE-01, BE-04A` | [x] | Package 4：收口既有 9 项业务缓存至 `pkg/cache`（清零剩余 7 处 `EvalCtx`、`dict` 负缓存、`PermCache`/`ParamCache` 去 `SCAN`、`mail` 缓存统一）+ 鉴权/授权缓存化与 `system` 查询收敛 |
| | `PERF-BE-05` | `services/gateway`, `pkg`, `auth`, `system` | P1 | `BE-01` | [x] | 网关契约反射缓存、消除 9× 路由查找、审计单趟解析与非缓存 `EVALSHA`（7 处缓存 `EvalCtx` 留待 Package 3/4） |
| | `PERF-BE-06` | `deploy/sql`, `auth,system,desk,commerce,vpn` | P0 | `BE-03` | [x] | `000035` 迁移删 61 个冗余索引（并替换 3 个无孪生 `rtrim` 索引）、补齐热查询/队列复合与部分索引并修失效查询（`dict_cache` 留待 Package 3/4） |
| | `PERF-BE-07` | `services/vpn,ai,auth,system`, `pkg/settings` | P1 | `BE-01, BE-04A` | [x] | VPN 补齐 Redis 接入/拆 3 Worker/加密缓存订阅链/修 Marzban 池、AI 渲染入 L1+L2 缓存、Settings 合并 `auth` 重复 RPC（暂不加客户端 L1）与租户可用态负缓存 |
| **Wave 3**<br>规模化收口 | `PERF-BE-08` | `pkg`, `services/gateway,auth` | P1 | `BE-04, BE-05` | [x] | `pkg/lock` 与 `LoginFailureStore` 内存封顶防 OOM、统一连接池、SSE 二级索引、River client 缓存与熔断/重试收口（`pkg/cache` 封顶与去 `SCAN` 已前移至 `BE-04A`/`BE-04`） |
| | `PERF-BE-09` | `services/commerce,system,vpn,desk,auth` | P1 | `BE-04A, BE-06` | [x] | 消除无 `LIMIT` 全表扫描、对账 168× 外调、日志微批入库与高频后台补偿收敛 |
| | `PERF-BE-10` | `services/resource,gateway`, `pkg/oss,excel` | P2 | `BE-02` | [x] | 大文件去多副本 20 MB 缓冲与重复哈希、导入导出流式化与锁外 I/O |

### 3.2 跨仓协同关联表（对应前端 `Saber` 工单）

| 前端工单 | 后端关联工单 / 模块 | 协同契约与注意事项 |
| :--- | :--- | :--- |
| `PERF-FE-03`（上传去二次 `GET blob`） | `PERF-BE-02` / `PERF-BE-10`（`services/resource`, `pkg/oss`） | 后端全链路不支持 `HEAD`（网关仅注册 `GET`、Local HMAC 硬编码 `"GET\n..."`、S3 SigV4 签入 `"GET"`、`GetPresignedURL` 仅允许 `PUT/GET`）。已定案由前端移除二次全量 `GET blob`，直接信任 `put-file` 服务端回执并由消费端兜底（零后端协议改动） |
| `PERF-FE-05`（商城报价与树缓存） | `PERF-BE-09` / `services/commerce`, `services/system` | 商城多 SKU 报价可配合评估后端批量报价接口；部门/字典树前端加短缓存，后端同步保障变更刷新 |
| `PERF-FE-02`（并行 `GetUserInfo`+`GetMenu`） | `PERF-BE-04`（`services/gateway`, `services/system`） | 前端并行拉取用户与菜单时，后端网关与 `system` 缓存化避免双路并发冲击 DB |

---

## 4. 逐单详细规格

### `PERF-BE-01` 底座热路径修复（GORM 日志 / JWT 黑名单 / Logger / MQ 轮询）

- **优先级 / 波次 / 依赖**：P0 / Wave 1 / 无前置依赖 / 状态：`[x]`
- **问题根因与代码定位**：
  1. `pkg/database/logger.go:84-164`（`GormLogger.Trace`, `gormCallerSkip`）：在判定是否需要打印日志之前，无条件执行 `fc()`（SQL 参数插值分配）、`gormCallerSkip()`（24 层 `runtime.Callers` 且循环内对单个 PC 逐一调用 `CallersFrames(pcs[i:i+1]).Next()`）和 `logger.Component("gorm").WithCallerSkip(...)`。
  2. `pkg/database/database.go:30-153`（`Config` struct tag / `applyDefaults()` / `InitGorm`）：Go 零值默认与 `deploy/nacos/dev/blade-common-dev.yaml:42` 为 `LogLevel = "info"`（注：`deploy/nacos/prod/blade-common-prod.yaml:54` 与 `commerce-api-prod.yaml:38` 已设 `DB.LogLevel: warn`）；生产与开发 Nacos 模板均显式写死 `MaxIdleConns: 10`（远低于 `MaxOpenConns = 100`）且未配置 `ConnMaxIdleTime`，高并发下连接频繁重建。
  3. `pkg/jwt/jwt.go:195-205,639-696` 与 `pkg/jwt/jwks.go:249`（`CompositeValidator.ValidateToken`, `JWKSValidator.ParseAndValidate`, `JWTHandler.ParseTokenCtx`, `ParseRefreshTokenCtx`, `IsTokenRevoked`）：验签前先查黑名单，且 `CompositeValidator` 与内层验证器重复调用 2–3 次 `IsTokenRevoked`（每次 SHA-256 + Redis `GET` + 包级 `blacklistMu.RLock()`），任意伪造 Bearer 头可触发 2–3× Redis 放大。
  4. `pkg/logger/logger.go:77-83,406-421` & `pkg/logger/handler.go:36,167`（`Logger.log`, `Handler.Handle`）：所有 `DEBUG`/`INFO` 日志均无条件执行 `runtime.Callers`，即便 `addSource == false` 时 `Handler.Handle` 会丢弃 `r.PC`（且 `deploy/nacos/prod/blade-common-prod.yaml:13` 显式开启 `Logging.AddSource: true`）；`services/gateway/internal/handler/access_log.go:256`、`pkg/rpc/rpc.go:167` 与 `GormLogger.Trace` 在热路径上每次构造一次性 `logger.Component(...)`。
  5. `pkg/mq/redis_stream.go:804-813` 与 `pkg/mq/mq.go:317-320`（`effectivePollInterval`, `(c *Config) applyDefaults()`）：将任何 `BlockTimeout > 100ms` 硬截断为 `50ms`（空闲时每订阅 20 QPS/Pod）；`DelayPollInterval` 默认 `50ms` 且未启用时后台 fallback `MemoryBroker` 仍空跑第二个 50ms 定时器；`cfg.Workers` 未用于并发消费，`XAck` 与 `reclaimPending` 逐条往返。
  6. `pkg/mq/outbox.go:175-313`（`OutboxRelay`）：在固定 3s 不续约锁内对多达 50 条记录逐条走带日志/追踪的 `r.db` 执行单行 `UPDATE`（50×3=150 DB 往返），局部变量 `pollDB` 仅用于 `Pluck`/`Find`；3 个服务空闲期每 `100ms` 产生 30 QPS 探测。
- **改造清单**：
  - [x] `GormLogger.Trace` 顶部先判定 `(err != nil && !ignored && l.LogLevel >= gormlogger.Error) || (slow && l.SlowThreshold != 0 && l.LogLevel >= gormlogger.Warn) || l.LogLevel >= gormlogger.Info`，不满足直接返回；`gormCallerSkip` 改为单次 `runtime.CallersFrames(pcs[:n])` 迭代器遍历（核验 `database_test.go` 行号断言一致；`Info` 级且未开 `AddSource` 时跳过 caller 计算）。
  - [x] `pkg/database/database.go` 新增 `ConnMaxIdleTime` 配置并将非 dev 默认 `LogLevel` 调整为 `"warn"`、默认 `MaxIdleConns` 提升至 `32`、配置 `SetConnMaxIdleTime(5 * time.Minute)`；**同步更新 `deploy/nacos/prod/blade-common-prod.yaml` 与 `dev`/`compose` 模板**：`DB.MaxIdleConns: 32`、`DB.ConnMaxIdleTime: 5m`、`Logging.AddSource: false`。
  - [x] `JWKSValidator` 与 `JWTHandler` 抽离纯密码学验签内部方法（不查黑名单），由 `CompositeValidator.ValidateToken` **验签通过后**仅执行 1 次 `IsTokenRevoked`（单独调用亦保留验签后校验，`ParseRefreshTokenCtx` 同理收敛）；因 go-zero `(*zeroredis.Redis).GetCtx` 已吞 `redis.Nil` 并返回 `("", nil)`，`IsTokenRevoked` 必须判断 `rErr == nil && val == ""`（而非 `errors.Is(rErr, redis.Nil)`，并配合 `hasMemBlacklist atomic.Bool` 兼顾降级/单测）。
  - [x] `Logger.log` 从 resolved handler（兼容 `*minLevelHandler` 与自定义 `slog.Handler`）读取 `addSource` 标志，仅在 `level >= LevelWarn || addSource` 时采集 `runtime.Callers`，并导出 `(*Logger).NeedsSource(slog.Level)` 供 `GormLogger.Info`/`Trace(isInfo)` 判定是否调用 `gormCallerSkip()`；将 `access_log.go`、`pkg/rpc/rpc.go`、`GormLogger` 的 `logger.Component(...)` 提升为包级只读实例。
  - [x] 移除 `RedisStreamBroker.effectivePollInterval()` 中的 `> 100ms -> 50ms` 截断，`(c *Config) applyDefaults()` 默认 `BlockTimeout` 设为 `1s–2s`、`DelayPollInterval` 设为 `500ms`，**同步更新 Nacos 模板（含 `blade-common-dev.yaml` 激活项及 `blade-common-prod.yaml` / `compose/blade-common-dev.yaml` 注释示例行）**；fallback `MemoryBroker` 延迟至降级时启动；支持单批 `XAck(ids...)` 批量确认（加 `defer` 刷出已成功 ID）。
  - [x] `OutboxRelay` 改用局部变量 `pollDB` 执行单条批量 `UPDATE blade_mq_outbox SET status = 1, updated_at = ? WHERE id IN ?`，并在循环顶部检查 `ctx.Err()`、取消/超时不写重试、`flushPublished` 使用 `context.WithoutCancel(ctx)` + `2s` 超时独立 Session 刷写 `Sent`（加 `defer` 兜底刷盘），拉长/续约 `LockTTL`（放宽至 `15s`；空闲 `PollInterval` 保持可配，后续按需调整）。
- **风险与注意事项**：停机时保持已有 `fetchCtx`（绑定 `stopFetchCh`）立即中断阻塞 `XRead`/`XReadGroup`，**切勿提前取消 `consumeCtx`**（保留用于排空在途消息与 `XAck`）；验签后查黑名单会使“已过期且已吊销”令牌错误从 `ErrTokenRevoked` 变为 `ErrTokenExpired`，须核对网关 401 映射与单测。
- **验收标准**：`.\scripts\check.ps1 -Target pkg -Race` 全绿；新增/验证单测：①垃圾 Bearer Token 触发 0 次 Redis `GET`，有效 Token 仅触发 1 次；②`GormLogger` 在 `Warn`/`Error` 级别快查路径不触发 `fc()`；③`OutboxRelay` 50 条批次仅产生 1 次 `UPDATE`。
- **实测验收结果（Wave 1）**：独立复核与最新门禁全绿——`.\scripts\check.ps1 -Target pkg -Race` **PASS**（21.6s）、`.\scripts\check.ps1 -Target gateway` **PASS**（45.13s）；本轮收口补充验证：`Logger.NeedsSource` 与 `GormLogger.Info`/`Trace(isInfo)` 按 `NeedsSource(slog.LevelInfo)` 判定 caller 解析（`TestGormLogger_InfoAddSourceCallerResolution`）、`OutboxRelay` 批次中段取消使用 `context.WithoutCancel` + `2s` 超时刷新 `Sent` 及混合成功失败批次（`TestOutboxRelay_MidBatchContextCancelFlushesPublishedAndStops`、`TestOutboxRelay_MixedSuccessAndFailureBatch`）、`RedisStreamBroker` 批量 `XAck`（`redis_batch_ack_test.go`）；连同前期单测覆盖无效/有效令牌 0/1 次 Redis `GET`、`Warn` 快查不调 `fc()`、50 条 Outbox 仅 1 次批量 `UPDATE`、秒级中断阻塞与默认不启 fallback 延迟轮询。

---

### `PERF-BE-02` 解除共享热行独占 `FOR UPDATE` 锁串行化与锁内远程 I/O

- **优先级 / 波次 / 依赖**：P0 / Wave 1 / 无前置依赖 / 状态：`[x]`
- **问题根因与代码定位**：
  1. `services/auth/internal/logic/session.go:171-225`、`password_reset.go:214-247`、`email_flow.go:339-406`：`lockSessionOwner` 对只读的 `blade_tenant` 执行 `FOR UPDATE`，将全租户登录、Refresh、Logout、密码重置全局串行；并在锁内调用 `LoginProtector.IsLocked`（跨服务 gRPC + Redis `GET`）与 `HashPassword`/`CheckPassword`（bcrypt ~50–100ms CPU）。注：`email_flow.go:339-406`（`consumeFlow`）未锁 `blade_tenant`，仅锁 `blade_user`（`:364`）与 `blade_email_flow`（`:372`），但锁内仍含 `IsLocked` 与 `CheckPassword` bcrypt。
  2. `services/resource/internal/server/resourceserver.go:118-154` & `storage_management.go:147-300`：`putFile` 对租户活跃 `blade_oss` 加 `FOR UPDATE`；`SaveOssConfig`/`EnableOssConfig` 在 `FOR UPDATE` 事务内执行 DNS 解析校验（`validateStorage`）与初始化。
  3. `services/commerce/internal/catalog/catalog.go:87-105`、`persistence/references.go:19-24`、`payment/recharge/direct_checkout.go:75-78`、`inventory/inventory.go:279`、`order/preview.go:173`、`payment/promo/lifecycle.go:55-314`、`payment/recharge/checkout.go:267-440`：`catalog.Parent`、`LockSaleableSKU`、`Store.reference`、`inventory.Preview`、`order/preview.go:173`（仅 `action == "upgrade" && !PreviewOnly` 落库 `UpgradeQuote` 时触发）对共享 `product`/`sku` 加 `FOR UPDATE`；`promo_campaign` 在事务早期被 `FOR UPDATE` 锁定并持锁执行路由解析、凭据解密、3 次用量统计与支付适配器构造（注：支付配置侧 `configuration/routing.go` 与 `custom_policy.go` 已为 `FOR SHARE`）。
  4. `services/vpn/internal/server/panel_registry.go:291`、`panel_plans.go:180-185` & `subscriptions.go:543-566`：`provisioningRoute`（`plan -> panel_plan + panel`）与 `lockPanelTarget` 对共享 `blade_vpn_panel`/`plan`/`panel_plan` 加 `FOR UPDATE`，且 `SetPanelPlanBinding`（`panel -> plan`）与 `provisioningRoute` 存在相反锁序隐患。
- **改造清单**：
  - [x] `auth`：`lockSessionOwner` 与 `password_reset.go` `SendPasswordResetCode` 中 `blade_tenant` 锁降级为 `clause.Locking{Strength: "SHARE"}`；将 `LoginProtector.IsLocked` 及 bcrypt 密码校验/哈希移出数据库事务（`useCredential` 在 `!logout` 分支读取 `snapshot` 后增加只读预判，过期/未知非宽限凭据跳过 `blade_user` 与 `IsLocked` 并保留已消费重放凭据进事务吊销会话族语义），事务内校验 `password_digest`/`security_revision`/`email_revision` 快照一致性。**`ConfirmPasswordReset` 移出 `HashPassword` 前必须先用事务前查出的 `pending.Digest` 预校验邮箱验证码，匹配后再算 bcrypt（防止未认证请求发错码触发 CPU DoS）**。
  - [x] `resource`：`putFile` 与 `storage_binding.go` `BindAttachmentStorage` 中 `blade_oss` 只读校验锁降级为 `FOR SHARE`（`blade_attach` 保持 `FOR UPDATE`）；`SaveOssConfig`/`EnableOssConfig` 将 `validateStorage` 与 `providerForConfig` 移到 `FOR UPDATE` 事务之前（先预读配置，进锁后校验指纹/凭据未漂移防 TOCTOU，更新时沿用空/`"******"` 原密钥）。
  - [x] `commerce`：复用方言兼容锁封装（仅 `persistence/references.go` 原生 SQL 保留 `DriverPostgres` 分支，GORM `clause.Locking{Strength: "SHARE"}` 已兼容 SQLite）：
    - 拆分 `catalog.ParentShare` 与 `catalog.ParentUpdate`：为 `entitlement.BindFile`（`entitlement/entitlement.go:126-146` 先调 `catalog.Parent` 再 `UPDATE blade_commerce_sku`）等后续修改 SKU 路径保留 `ParentUpdate`，严禁统一改 `FOR SHARE` 触发 `FOR SHARE -> FOR NO KEY UPDATE` 锁升级死锁（`40P01`）；同步将 `order/direct_fulfill.go` `FulfillDirectPurchase` 与 `inventory/batch_ops.go` `lockCatalogForCards` 中 `product`/`sku` 只读校验锁降级为 `domain.LockShare`（`card` 保持 `UPDATE` 锁）。
    - 单独保护 `DeleteCatalog(SKU)`（`persistence/store.go:592-603`）：直接锁 `product(S) + sku(U)`，防止经 `t.skuParent`（`Store.reference`）降 `FOR SHARE` 后再 `FOR UPDATE` 删 `sku` 引发锁升级死锁。
    - 移除 `inventory.Preview` 外层写锁事务；`checkout.go` 已将 `ResolveRoute`、`notifyURL` 校验与 `s.adapter(preRoute)`（含错误/退出路径 `clear(preRoute.Fields)`）全部移至 `session.Transaction` 之前，事务内改调 `configuration.LockActiveRouteMeta` 执行 `FOR SHARE` 版本与字段漂移校验（漂移返回 `CommerceConflict`，零 AES-GCM 解密），并同步更新 `checkout_postgres_test.go`（提前切换 `NewAdapter` 断言）；活动配额预留改为事务末期原子条件更新（严禁对 `promo_campaign`/`promo_code` 先 `FOR SHARE` 再 `UPDATE`），且 **`promo.ReserveUsage`（`promo/lifecycle.go:138-151`）已补 `AND lock_version = ?`** 防管理员并发修改 `ACTIVE` 活动规则导致的 TOCTOU（`CommitUsageOnPaid`/`ReleaseUsage` 保留排他锁）。
  - [x] `vpn`：`provisioningRoute` 与 `lockPanelTarget` 降级为 `FOR SHARE`；**同步统一 `SetPanelPlanBinding`（`panel_plans.go:180-185`，原 `panel -> plan`）与 `provisioningRoute`（原 `plan -> panel`）锁序为 `plan -> panel`**，消除并发绑定死锁。
- **风险与注意事项**：SQLite 不支持 `FOR SHARE`，需保证方言判断封装正确；严格遵守“先父后子”、“先 `plan` 后 `panel`”及不先 `FOR SHARE` 后 `UPDATE` 同行的锁纪律。
- **验收标准**：`.\scripts\check.ps1 -Target auth`、`resource`、`commerce`、`vpn` 全绿；PostgreSQL 并发集成测试验证多用户同租户登录、同商品下单、同面板续费及并发上传不互锁，且与管理员并发修改仍强一致互斥、无 `40P01` 死锁。
- **实测验收结果（Wave 1）**：独立复核与各模块门禁通过——`auth -Race`（171.63s）、`resource`（6.69s）、`commerce -Race`（独立复核 33.07s，同步更新 `checkout_postgres_test.go` 后复测 29.99s）、`vpn -Race`（10.9s，注：`TestVPNBootstrap/nacos` 因未设 `BLADE_TEST_VPN_NACOS_ADDR` 按预期 skip）全部 **PASS**；新增/验证 `auth` `session_lock_test.go`（`FOR SHARE` 与 `useCredential` 快败跳过预查）、`resource` `storage_binding_lock_test.go`（`blade_oss` `FOR SHARE`/`blade_attach` `FOR UPDATE`）、`commerce` `checkout` 适配失败 0 孤儿单/零解密/路由漂移与 `direct_fulfill`/`lockCatalogForCards`/`BindFile`/`DeleteCatalog(SKU)`/`promo.ReserveUsage` `lock_version` 漂移、`vpn` `panel_plans_lock_order_test.go` 锁序统一单测全部通过。**未测项注明**：需要真实 PostgreSQL 实例的 `//go:build integration` 并发不互锁集成测试（含 `checkout_postgres_test.go` 等）待在 PG 联调环境补跑验证——本轮仅完成 `go test -tags=integration -run=^$` 编译检查，尚未连接真实 PG 实例实跑并发集成测试。

---

### `PERF-BE-03` 消除履约嵌套子事务、VPN 取消死循环与热路径 `HasTable`/`HasColumn`

- **优先级 / 波次 / 依赖**：P0 / Wave 1 / 无前置依赖 / 状态：`[x]`
- **问题根因与代码定位**：
  1. `services/commerce/internal/fulfillment/fulfillment.go:14-29` & `persistence/store.go:217-242`、`references.go:236-252`：`Store.Create` 每次单条插入开启 `s.db.Transaction`，在外层事务中生成 PG `SAVEPOINT` + `RELEASE SAVEPOINT` 并执行 `FOR UPDATE` 引用校验。每张卡产生 6 条 SQL（`1 UPDATE + SAVEPOINT + 2 SELECT FOR UPDATE + INSERT + RELEASE`），100 张卡密订单产生 **`600 SQL + 100 SAVEPOINT`**（突破 PG 64-subxid `SubtransControlLock` 全局瓶颈）。
  2. `services/vpn/internal/server/cancel_lifecycle.go:298-306,569-708`：`processPendingCancellationsPG` 认领任务无退避时间列，Marzban 失败时 `defer` 立刻清零 `lease_token = 0`，外层 20 次循环每 2 秒将最低 ID 失败行连打 20 次并永久饿死后续任务（同步 `CancelFulfillment` 失败 `defer` 亦直接清零）。
  3. 热路径每次请求查询 `information_schema`：`services/auth/internal/logic/tokenlogic.go:277`（`resolveRoleName`）、`registerlogic.go:282,302`、`services/vpn/internal/server/direct_renewal.go:14-36`（持锁事务内调 `HasColumn`）、`services/system/internal/server/server.go:76`、`batch4a.go:203,307,380,590,772,1018(×2),1064(×2)`、`menu.go:185,192`（事务内）、`role.go:237`、`user.go:713,757,883`、`services/desk/internal/server/deskserver.go:224`、`inbox.go:109,237`（含补齐 `system` 漏列 7 处行位/8 次 `HasTable`）。
- **改造清单**：
  - [x] `commerce`：新增 `inventory.SellBatch(ctx, s, cardIDs, itemID)`（单条 `UPDATE ... WHERE id IN ? AND status = 1`）与 `persistence.CreateDeliveries(ctx, deliveries)`（`CreateInBatches(&deliveries, 250)` 使用 `SkipDefaultTransaction: true` 跳过嵌套子事务，参考 `CreateCards` 单次引用校验 + 批量 `INSERT`），替换 `fulfillment.Complete` 的循环单条操作；保留 `Store.Create` 现有局部回滚语义，不轻易篡改非批接口。
  - [x] `vpn`：**Wave 1** 复用 `blade_vpn_subscription` 现有 `next_attempt` 列（取消行 `status = 5` 与开通轮询 `status BETWEEN 1 AND 4` 不冲突）+ 将 `cancelBackoffs` 迁入 `Server` 结构体（`cancelBackoffTracker`，4096 上限 LRU 淘汰并隔离多实例）与当批 `failedSeen` 跳过已失败行（同步在 `claimNextCancellationPG`、`processPendingCancellationsCAS` 加 `next_attempt` 过滤，并在 `reconcileCancellingRenewal` 取消成功时清零 `next_attempt`）；待 **Wave 2**（`PERF-BE-06` `000035`）新增 `cancel_next_attempt` 列后迁移至独立列。
  - [x] 全仓热路径 `DB.Migrator().HasTable` / `HasColumn`（含 `system` 补齐的 7 处/8 次）统一按 **`*gorm.DB` 指针绑定缓存**（对齐 `services/system/internal/svc/servicecontext.go:187-198` 模式，严禁使用污染多 DB 单测的全局 `sync.Once`），且**仅缓存 `exists == true`**（防止单测先构造服务后建表导致 `false` 脏缓存）。
- **验收标准**：`.\scripts\check.ps1 -Target commerce`、`vpn`、`auth`、`system`、`desk` 全绿；单测验证 100 卡密履约 SQL 数降至 `< 15` 且无 `SAVEPOINT`；单测验证 Marzban 持续报错时取消任务按退避间隔跳过重试且不阻塞后续订单取消。
- **实测验收结果（Wave 1）**：独立复核与门禁通过——`commerce -Race`（独立复核 33.07s，最新复测 29.99s）、`vpn -Race`（10.9s，注：`TestVPNBootstrap/nacos` 按预期 skip）、`auth -Race`（171.63s）、`system`（24.12s）、`desk`（5s）全部 **PASS**；`TestComplete100CardsBatchSQLBudgetAndNoSavepoint` 与 `TestCreateDeliveries_LargeBatchNoSavepoint`（300 条 0 `SAVEPOINT`）验证履约批处理无嵌套子事务、`vpn` `cancelBackoffTracker` 多实例隔离/退避与 `failedSeen` 跳过、4 服务 `HasTable`/`HasColumn` 缓存单测全部通过。**未测项注明**：需要真实 PostgreSQL 实例的 `//go:build integration` 集成测试待在 PG 联调环境补跑验证（本轮仅通过 `integration` 标签编译检查）。

---

### `PERF-BE-04A` 通用缓存底座升级（Package 3 — `pkg/cache` 与 `pkg/metrics` 演进）

- **优先级 / 波次 / 依赖**：P0 / Wave 2 / 依赖 `PERF-BE-01` / 状态：`[x]`
- **问题根因与代码定位**：
  1. `pkg/cache/cache.go:59-292` & `singleflight.go`：健康 Redis 路径下 `Get`/`Set` 仍抢 `c.mu.Lock()`；进程内 `mem` 无容量上限与淘汰；`DeleteByPrefix` 执行全库 `SCAN`；仅支持秒级 `SetexCtx`，缺少负缓存、TTL 抖动、独立短超时、写栅栏、可插拔 Codec、`Clone` 防并发污染及指标上报；`pkg/cache/cache_test.go:551-580` 白盒直写 `c.mem` 需配合同步调整。
  2. `pkg/redis/redis.go:18-260`、`pkg/crypto/aad.go` & `pkg/metrics/metrics.go:76-353`：`*zeroredis.Redis` 未暴露 `PsetexCtx` 且全局读/写超时达 `30s/10s`，缓存操作未自控短超时；全局 `crypto.Encrypt/Decrypt` 单密钥且兼容明文回退，不支持密钥轮换与 AAD 绑定；`pkg/metrics` 尚无通用缓存命中/回源/失效/耗时指标。
  3. **全仓 9 项既有共享缓存痛点**：
     - `services/system/internal/server/dict_cache.go`：2 处裸 `EvalCtx`、热读 2 RTT、无空值负缓存（未知字典触发 2 次 DB 扫描）、无抖动/失效重试/指标；
     - `services/system/internal/server/settings_cache.go` & `setting_doc_cache.go`：5 处裸 `EvalCtx`、Key 缺 HashTag 在 Redis Cluster 触发 `CROSSSLOT`、无独立短超时与抖动、`PublicSite` 依赖多副本易漂移的 `now().UnixMicro()` 墙钟栅栏；
     - `services/gateway/internal/svc/servicecontext.go:173-330` & `handler/system_handler.go:579,617`：`PermCache` 未设 `DisableLocalMemory: true` 且 RBAC 广播/授权触发全库 `SCAN`（`system_handler.go` 误传 `""` 清全库）；
     - `services/system/internal/svc/servicecontext.go:119-122` & `server/param.go:260`：`ParamCache` 未禁本地内存且删参触发 `SCAN`；
     - `services/system/internal/mail/{resolver,brand,templates}.go`：3 套手写 Redis 缓存缺 Singleflight、写栅栏、短超时、抖动、失效重试与指标。
- **已确认设计决策（Package 3 定稿）**：
  1. **`pkg/cache` 采用“默认纯 L2 安全基线 + Opt-in `LocalL1TTL` 高低搭配”**：`LocalL1TTL` 默认 `0`（安全敏感业务强制 `DisableLocalMemory: true`），不可变/低频参考数据按需开启有界短 L1+L2，启用 `EncryptedCodec` 时默认禁止 L1。
  2. **`pkg/settings.Client` / `auth/settings_policy.go` 暂不加客户端 L1**：保持安全开关写后 0 延迟跨副本可见，后续 `PERF-BE-07` 仅合并 `auth` 单次动作重复 RPC。
  3. **`pkg/metrics` 新增 3 个 Counter + 1 个仅统计 L2 远端/回源/失效的耗时 Histogram**：跳过 L1 内存命中耗时打点，避免拖慢纳秒级本地路径。
  4. **本轮代码边界**：`PERF-BE-04A` 严格聚焦 `pkg/cache` + `pkg/metrics` 升级与 `-Race` 门禁验收；既有 9 项业务缓存迁入底座收口至 `PERF-BE-04`（Package 4）。
- **改造清单**：
  - [x] **保持既有 API 向后兼容 + 统一 Key / Cluster HashTag**：保留 `RemoteStore`/`Options`/`Cache[T]`/`NewCache`/`Get`/`Set`/`Delete`/`DeleteByPrefix`（标注 `Deprecated`）/`GetOrLoad`/`Singleflight`；新增 `FormatKey(service, domain, hashTag, key)` 按 `blade:<service>:<domain>:{<hashtag>}:<key>` 格式化并拒绝非 hashtag 段含 `{` 或 `}`；新增 `MaxValueBytes`（默认 256 KiB）防 BigKey 跳过写入；内部通过可选接口断言复用 `*zeroredis.Redis` 原生能力（`ScriptRunCtx`/`IncrCtx`/`PipelinedCtx`）。
  - [x] **O(1) 版本化命名空间（Epoch，0-SCAN）**：实现 `GetInScope`/`GetOrLoadInScope`/`InvalidateScope`/`InvalidateAll`；可选 `EnableGlobalEpoch`（双层 Epoch 经 `PipelinedCtx` 1 RTT 读取）；`epochBumpScript`（`EVALSHA`）首次不存在写当前 `UnixMilli > 0`、存在则 `INCR`，防 `allkeys-lru` 淘汰归零复活旧 `e0` 键。
  - [x] **防慢回填双模写栅栏（全部包级 `*zeroredis.Script` + `ScriptRunCtx` `EVALSHA`、100% 静态 `KEYS[]`、同 `{hashtag}` Slot）**：
    - **Generation 令牌模式**（`GetOrLoadWithGeneration`/`InvalidateKey`）：固定双键 `KEYS=[dataKey, genKey]`，热命中走 1 次普通 `GET`（0 Lua、1 RTT）；miss 进 Singleflight 后由 `genAcquireScript` 1 RTT 完成 Double-Check + 取/初始化 `gen`，`genBackfillScript` 校验令牌并按剩余 TTL 写入（正/负缓存均受护，`genKey` 被逐出亦 Fail-Closed 拒绝），`genInvalidateScript` 原子推进令牌并 `DEL dataKey`。
    - **Monotonic Revision 单调版本模式**（`GetOrLoadWithRevision`/`InvalidateRevision` + `RevisionedValue[T]`）：`revBackfillScript` 校验 `ver >= fence` 写入并在 `ver > fence` 时同步推进 `fence`（防并发旧读覆盖新读），`revInvalidateScript` 原子推进 `max(cur, committedRev)` 并 `DEL dataKey`。
  - [x] **负缓存 + TTL 抖动 + 独立短超时 + 有界失效重试**：导出 `ErrNotFound` 与 `"\x00blade:neg:v1"` 负缓存哨兵（默认 `NegativeTTL = 30s`，仅 loader 显式返回 `ErrNotFound` 触发，受写栅栏保护）；`math/rand/v2` 无锁 ±10% 抖动（支持 `TTLJitterRatio` 负值关闭与 `MaxTTL` 硬顶截断，毫秒 TTL 走 `setPXScript` `SET PX`，非脚本 Store 自动回退 `SetexCtx`）；独立 `ReadTimeout`（默认 150ms）/`WriteTimeout`（默认 300ms）/`InvalidateTimeout`（`context.WithoutCancel` 2s）；3 次指数退避失效重试（50ms → 100ms），耗尽上报失败指标并打 `ERROR` 日志。
  - [x] **可插拔 `Codec[T]` / `KeyedCodec[T]` 与 `Clone` 钩子**：默认 `JSONCodec[T]`；基于 `pkg/crypto.EncryptAAD`/`DecryptAAD` 实现多密钥环 `EncryptedCodec[T]`（密文 `enc:v1:<kid>:...`、默认 `BindKeyAAD: true` 绑定完整缓存 Key 防跨租户密文移植、解密/验签失败返回 `ErrDecryptFailed` 由 `Cache` 删键自愈并记 `corrupt` 指标按 miss 安全回源）；支持可选 `Clone func(T) T` 隔离 Singleflight 同批共享与本地内存可变引用污染。
  - [x] **兼容本地模式封顶 + Opt-in `LocalL1TTL` 高低搭配**：基于 `container/list` + `map` 实现有界 `localLRU[T]`（默认 `MaxLocalEntries = 10000`，支持 `negative` 标记与本地 Epoch 对称失效）；新增 `hasLocalEntries atomic.Bool`（锁内严格维护，健康纯 Redis 路径 0 互斥锁）；新增默认 `0` 的 `LocalL1TTL` 与 `PurgeLocal`/`PurgeLocalScope`/`PurgeLocalAll`（强制 `LocalL1TTL <= DefaultTTL`，配置 `EncryptedCodec` 时默认禁止 L1）；同步调整 `pkg/cache/cache_test.go:551-580` 白盒测试辅助方法。
  - [x] **统一低基数指标（`pkg/metrics`）**：在 `Collector` 新增 4 项指标——`blade_cache_requests_total{namespace,result}`（`hit/neg_hit/miss/local_hit/error/corrupt`）、`blade_cache_loads_total{namespace,result}`（`ok/not_found/error/panic/stale_skip/oversize_skip`）、`blade_cache_invalidations_total{namespace,mode,result}`（`key/scope_epoch/global_epoch/prefix` × `ok/retry_ok/failed`）及 `blade_cache_operation_duration_seconds{namespace,operation}`（仅统计 L2 远端/回源/失效耗时，跳过 L1 命中）；同步更新 `collectors()` 与 `pkg/metrics/metrics_test.go`（保留既有 `blade_settings_*` 指标）。
- **全仓缓存接入矩阵（20 项汇总，7 要素与层级归属）**：

| # | 归属服务 & 规范 Key（Namespace） | 工单 | 层级定位 | 失效触发源 | 慢回填栅栏 | 负缓存 | 加密 | 降级与体积上限/TTL |
| :-: | :--- | :---: | :---: | :--- | :--- | :---: | :---: | :--- |
| 1 | `gateway` `perm` (`blade:gateway:perm:{<tid>}:e<g>_<s>:<uid>:<roleIds>`) | `BE-04` | L2（压测按需 L1 2–5s） | `RBACChangedEvent`、`GrantRoleMenus`/`GrantRoleDataScope` | 双层 Epoch | 否 | 否 | 故障直查 `System`；64KB / 5m |
| 2 | `system` `dict` (`blade:system:dict:{<sha256(code)>}:rows`) | `BE-04` | L1+L2（L1 3–5s） | `SaveDict`（新旧 code）、`DeleteDicts` | Generation | **是**（15s） | 否 | 回源 DB（>500 行不缓存）；128KB / 30s |
| 3 | `system` `setting` (`blade:system:setting:{<tid>}:<ns>:<key>`) | `BE-04` | **纯 L2** | `UpdateManagedSetting` 提交后 `InvalidateRevision` | Revision | 否 | 否 | 回源 DB，保留 `ReadAuthoritative`；4KB / ≤30s |
| 4 | `system` `setting_doc` (`blade:system:setting_doc:{<tid>}:<group>`) | `BE-04` | **纯 L2** | `UpdateSettingDoc` 提交后 `InvalidateRevision` | Revision + `Clone` | 否 | 否 | 回源 DB；64KB / ≤30s |
| 5 | `system` `public_site` (`blade:system:public_site:{<tid>}:cfg`) | `BE-04` | L1+L2（L1 3–5s） | `UpdateSettingDoc(general/legal)`、`SaveTenant`/`DeleteTenants` | Generation + `Clone` | 否 | 否 | 回源聚合（淘汰 `UnixMicro`）；32KB / ≤30s |
| 6 | `system` `param` (`blade:system:param:{<tid>}:e<s>:<paramKey>`) | `BE-04` | **纯 L2** | `SaveParam` 精确失效、`DeleteParams` `InvalidateScope` | Scope Epoch + Gen | 可选（30s） | 否 | 回源 DB（淘汰 `SCAN`）；16KB / 10m |
| 7 | `system` `mail_resolved` (`blade:system:mail_resolved:{<tid>}:e<g>_<s>:eff`) | `BE-04` | **纯 L2** | 租户通道/策略变更 `InvalidateScope`，`000000` 调 `InvalidateAll` | 双层 Epoch + Gen | 否 | 否 | 仅存非敏感元数据；回源 DB；8KB / ≤30s |
| 8 | `system` `mail_brand` (`blade:system:mail_brand:{<tid>}:profile`) | `BE-04` | **纯 L2** | `SaveBrandProfile` / `UpdateChannelPolicy` | Revision | 否 | 否 | 回源 DB；16KB / ≤30s |
| 9 | `system` `mail_template` (`blade:system:mail_template:{<tid>}:<scene>:<locale>`) | `BE-04` | **纯 L2** | `SaveTemplate` / `ResetTemplate` `InvalidateKey` | Generation | **是**（30s） | 否 | 回源 DB / 默认模板；64KB / ≤30s |
| 10 | `gateway` `user_identity` (`blade:gateway:user_id:{<tid>}:e<g>_<s>:<uid>`) | `BE-04` | **纯 L2** | `RBACChangedEvent`（`save_user`/`delete_users`/`reset_password`/角色或租户禁用） | 双层 Epoch + Gen | **是**（15s） | 否 | 直连 `System.GetUser`；4KB / 30–60s |
| 11 | `system` `rbac_actor` (`blade:system:rbac:{<tid>}:e<g>_<s>:<uid>`) | `BE-04` | **纯 L2** | 写路径事务后同步失效（租户用户/角色/全局菜单 Epoch） | 双层 Epoch + Gen | **是**（15s） | 否 | 回源 DB 事务查；32KB / 30–60s |
| 12 | `system` `dept_tree` (`blade:system:dept_tree:{<tid>}:e<s>:all`) | `BE-04` | **纯 L2** | `SaveDept` / `DeleteDepts` `InvalidateScope` | Scope Epoch + Gen | 否 | 否 | 回源 DB；256KB / 5m |
| 13 | `system` `platform_menus` (`blade:system:platform_menus:{global}:ids`) | `BE-04` | L1+L2（L1 5–10s） | `SaveMenu` / `DeleteMenus` `InvalidateKey` | Generation | 否 | 否 | 回源 DB；16KB / 5m |
| 14 | `system` `tenant_active` (`blade:system:tenant_active:{<tid>}:ok`) | `BE-07` | **纯 L2** | `SaveTenant` / `DeleteTenants` `InvalidateKey` | Generation | **是**（30s） | 否 | 回源 DB 查 `blade_tenant`；256B / ≤30s |
| 15 | `system` `region_tree` (`blade:system:region:{global}:e<s>:tree:<parent>`) | `BE-09` | L1+L2（L1 5s） | `SaveRegion` / `DeleteRegions` `InvalidateScope("global")` | Scope Epoch | **是**（60s） | 否 | 回源 DB；`MaxValueBytes=2MiB` / 30m |
| 16 | `auth` `email_login_cfg` (`blade:auth:email_cfg:{<tid>}:v1`) | `BE-07` | **纯 L2** | 短 TTL 自然失效 | TTL + SF | 否 | 否 | 回源 RPC（异常 fail-closed）；2KB / 15–30s |
| 17 | `auth` / `pkg/settings` 读路径 | `BE-07` | **不加客户端 L1** | 依赖 `system` 纯 L2 共享缓存，写后 0 延迟可见 | N/A | N/A | N/A | 仅合并单次登录/解锁重复 RPC；2KB |
| 18 | `ai` `prompt_meta` / `prompt_ver` (`blade:ai:prompt_meta:{<tid>}:<sha256(code)>` / `prompt_ver:{<tid>}:<verId>`) | `BE-07` | `meta`: **纯 L2**<br>`ver`: **L1+L2**（L1 5–10m） | `Publish`/`Disable`/`Rollback`/`Delete` 失效 `meta`；`ver` 不可变 | `meta`: Gen/Rev<br>`ver`: 不可变 | **是**（30s） | 否 | 回源 PG（AST 归 L0）；8KB(5m) / 128KB(30m) |
| 19 | `vpn` `sub_link` (`blade:vpn:sub_link:{<panelKey>}:e<s>:<tid>:<acctId>:<subId>`) | `BE-07` | **纯 L2** | 停用/重置/改配/取消/换面板(`InvalidateScope`)/删面板（置于 `ReadAuthoritative`、鉴权与 `active` 校验之后） | `{panelKey}` Scope Epoch + Generation | **是**（10s） | **是**（`EncryptedCodec` + Key-AAD） | 解密/Redis 失败安全回源 Marzban；4KB / 60s |
| 20 | `vpn` `panel_meta` & `panel_ver` (`blade:vpn:panel_meta:{global}:<panelKey>` / `panel_ver:{global}:<panelId>`) | `BE-07` | **纯 L2** | `UpdatePanel`/`DeletePanel`/`SetPanelStatus` `InvalidateRevision` / `InvalidateKey`（不影响 `panels.go:334` 探活） | `meta`: Revision<br>`ver`: Generation | **是**（15s） | 仅存非敏字段/密文原文 | 回源 DB/面板；4KB / 30–60s |
| 21 | `commerce` `user_sync` (`blade:commerce:user_sync:{<tid>}:watermark`) | `BE-09` | **纯 L2**（Redis 水位） | 增量同步后推进水位（`TTL=24h`）；超过 30m `LastFullSyncMs` 自动回退全量兜底 | 跨副本单调水位（5s 重叠窗 + `ServerTimeUnixMs`） | 否 | 否 | 无 Redis/Miss 退回本地水位或全量；256KB / 24h |

- **验收标准**：`.\scripts\check.ps1 -Target pkg -Race` 全绿；单测全覆盖：①50 并发 Singleflight / 调用方取消隔离 / Panic 恢复 / `Clone` 防并发污染；②`ErrNotFound` 负缓存与写栅栏拦截；③Epoch 0-SCAN 租户/全局失效与防 `allkeys-lru` 复活；④Generation/Revision 慢回填并发竞态（含 `remaining <= 0` 跳过）；⑤`EncryptedCodec` 多密钥无缝轮换 + 篡改/跨键 AAD 自愈降级；⑥150ms/300ms 超时快速降级与 3 次失效退避重试；⑦Opt-in `LocalL1TTL` 与 `PurgeLocal*`；⑧有界本地 LRU 封顶与健康 Redis 0 锁快路径微基准测试（`BenchmarkCache_RedisHit_ZeroLocalLock`、`BenchmarkCache_GenerationHit`、`BenchmarkEncryptedCodec`、`BenchmarkLocalLRU`）。
- **实测验收结果（Package 3）**：
  - 门禁验证：独立只读复核 `.\scripts\check.ps1 -Target pkg -Race` **PASS**（19.84s，含 `gofmt`、`scripts` vet/test、Protobuf 校验、三项契约门禁、`check-logging` 466 文件 0 违规、`check-arch` 547 文件 0 违规、`pkg` `go vet` & `go test -race`），`services/gateway` 与 `services/system` `go vet ./...` 均 0 错误；
  - 4 项微基准测试（Windows amd64, `-benchmem`）：
    - `BenchmarkCache_RedisHit_ZeroLocalLock-20`：`126730` ops，`8090 ns/op`，`1805 B/op`，`47 allocs/op`
    - `BenchmarkCache_GenerationHit-20`：`125874` ops，`9684 ns/op`，`1802 B/op`，`47 allocs/op`
    - `BenchmarkEncryptedCodec-20`：`284776` ops，`3794 ns/op`，`4035 B/op`，`28 allocs/op`
    - `BenchmarkLocalLRU-20`：`48873465` ops，`22.63 ns/op`，`0 B/op`，`0 allocs/op`

---

### `PERF-BE-04` 全链路鉴权/授权缓存化、既有业务缓存收口与 `system` 查询收敛（Package 4）

- **优先级 / 波次 / 依赖**：P0 / Wave 2 / 依赖 `PERF-BE-01, PERF-BE-04A` / 状态：`[x]`
- **问题根因与代码定位**：
  1. `services/gateway/internal/handler/routes.go:618-696`、`contract_runtime.go:463-525` & `services/gateway/internal/svc/servicecontext.go:174`：`permissionLoadMiddleware` 与同构兜底 `ensurePermissions` 对 100% 认证请求无缓存调用 `SystemClient.GetUser`；未启用 MQ 时 `PermCache == nil`，再额外调 `GetUserRoutes`；`PermCache` 广播及 `system_handler.go:579,617` 触发全库 `SCAN`。
  2. `pkg/rpc/contract_auth.go:189-196` & `pkg/rpc/business_authorizer.go:100-149`：`systemBusinessAuthorizer.Authorize` 对权限数组串行循环发起 `ResolveBusinessAccess` gRPC。但扫描全仓 133 个 `REALTIME_RESOLVE` RPC 中，多权限码 RPC 仅 7 个且全部为 `ANY` 模式（0 个 `ALL`，首个命中即短路）。
  3. `services/system/internal/server/business_access.go:56-227`、`server.go:46-89`、`user.go:36-865`：`ResolveBusinessAccess`、`commerce_users.go:54`、`vpn_options.go:54` 每次请求新建 `NewSystemServer(&svc.ServiceContext{DB: tx})`（重建 `DefaultSettingsRegistry` 与 `settingCache`/`settingDocCache` 并丢弃 `svcCtx.Redis`；注：`pkg/translation/translation.go:36,46-75` 已有包级 `parsedModels sync.Map` 缓存结构体 tag 反射，仅分配 `Resolver`/闭包与 3 项 map）；`resolveBusinessAccess` 调用 2 次 `currentActor` + 第 3 次查 `blade_role` + 全扫 `blade_dept`（单次常规 10–13 条、带 `TargetUserId` 可达 14 条 SQL）；`SaveUser` 调用 3–4 次 `currentActor`；`ListUsers` 加载未使用的按钮权限。
  4. `services/system/internal/server/batch4a.go:1014-1086`：`GetUserTopMenus` 循环内调 `filterRoutesByTopMenu`（`4M` 次）叠加外层 2 次 `HasTable` + 1 次 `Find`，顶栏自身共 **`4M+3`** 次 SQL（计入 `GetUserRoutes` 为 **`4M+6..10`**）。
  5. `services/system/internal/server/{dict_cache,settings_cache,setting_doc_cache,param}.go` & `services/system/internal/mail/{resolver,brand,templates}.go`：尚存 3 套手写缓存（7 处裸 `EvalCtx`、缺 HashTag、`dict_cache` 无负缓存、`PublicSite` 墙钟栅栏）、`ParamCache` 删参 `SCAN` 与 3 套手写邮件 Redis 缓存。
- **改造清单**：
  - [x] `system`：新增轻量 `s.withDB(tx)` 复用共享只读组件（注册表、缓存、翻译器、Redis），替换事务内 3 处 `NewSystemServer(...)`。
  - [x] `system`：`resolveBusinessAccess` 改为调用 `resolveUserDataScopeForActor(ctx, actor)`；`SaveUser`/`DeleteUsers`/`ResetPassword`/`ResolveUnlockUsers`/`GetDepartmentMonthlyReport` 透传已加载 `actor`（`ListUsers` 改用仅身份投影避免加载全量菜单）。
  - [x] `system`：`GetUserTopMenus` 批量加载 `blade_top_menu_setting WHERE top_menu_id IN ?` 并缓存 `HasTable`，将 `4M+3` 收敛为 2 次数据查询。
  - [x] **既有业务缓存统一迁入 `pkg/cache`（收口 Package 4）**：
    - `system`：`dict_cache.go` 切 Generation + `ErrNotFound` 负缓存 + L1+L2（3–5s）；`settings_cache.go` 与 `setting_doc_cache.go` 切 Monotonic Revision（`MaxTTL=30s`、`Clone=proto.Clone`、`{tid}` HashTag 根治 Cluster `CROSSSLOT`，保留 `blade_settings_*` 领域指标），`PublicSite` 改用 Generation 消除 `UnixMicro` 墙钟漂移并可配 3–5s 短 L1；**清零全仓剩余 7 处 `EvalCtx`**；`ParamCache` 切纯 L2 + Scope Epoch 淘汰 `param.go:260` `SCAN`；统一收口 `system/mail` 3 套手写缓存（`mail_resolved`/`mail_brand`/`mail_template`）。
    - `gateway`：`PermCache` 迁入 `pkg/cache` 纯 L2 + 双层 Epoch（彻底淘汰 `servicecontext.go:326-328` 与 `system_handler.go:579,617` `DeleteByPrefix` `SCAN`，并将 `system_handler.go` 误清全库收敛为租户级 `InvalidateScope(ctx, tenantID)`；仅待压测证伪后再按需配 2–5s `LocalL1TTL` + 广播 `PurgeLocal*`）。
  - [x] 为网关 `permissionLoadMiddleware` 与 `contract_runtime.go:463-525` `ensurePermissions` 同步引入 `user_identity`（用户状态、角色、租户、版本摘要）及 `system` `rbac_actor`/`dept_tree`/`platform_menus` 缓存（基于 `pkg/cache`：`user_identity`/`rbac_actor`/`dept_tree` 强制纯 L2 + Epoch/Generation，`platform_menus` 可配 5–10s L1+L2 + `singleflight`），订阅已有 `RBACChangedEvent` 驱动实时失效；多权限批量 `ResolveBusinessAccessBatch` 优先级低于缓存化，后续按需评估（全仓仅 7 个 `ANY` RPC 受益）。
- **验收标准**：`.\scripts\check.ps1 -Target system`、`gateway`、`pkg`（如改 proto 需过全部模块契约门禁）；`git grep EvalCtx -- pkg services ':!*_test.go'` 归零且全仓无业务热路径调用 `DeleteByPrefix` `SCAN`；验证 `ResolveBusinessAccess` 单次 SQL 降至 ≤ 4 条（命中缓存 0 SQL），权限/状态变更事件下发后缓存立即失效。
- **实测验收结果（Package 4）**：
  - 全仓扫描验证：`git grep -n EvalCtx -- pkg services ':!*_test.go'` 与 `git grep -n DeleteByPrefix -- services ':!*_test.go'` 均返回 **0 命中**；`LocalL1TTL` 仅用于 `dict`、`public_site`、`platform_menus`（及 `BE-07` `prompt_ver`），安全/权限缓存严格保持 `DisableLocalMemory: true, LocalL1TTL: 0`；`blade_settings_*` 指标完整保留。
  - 独立 `-Race` 门禁验证：`.\scripts\check.ps1 -Target system -Race` **PASS**（模块测试 `37.19s` / 总计 `53s`）、`.\scripts\check.ps1 -Target gateway -Race` **PASS**（模块测试 `121.82s` / 总计 `2m18s`），`check-logging`（469 文件 0 违规）与 `check-arch`（550 文件 0 违规）全部通过。

---

### `PERF-BE-05` 网关热路径与中间件瘦身 + 非缓存 `EVALSHA`

- **优先级 / 波次 / 依赖**：P1 / Wave 2 / 依赖 `PERF-BE-01` / 状态：`[x]`（非缓存 7 处 `EvalCtx` 已全量迁移 `ScriptRunCtx`，`dict_cache.go`/`setting_doc_cache.go`/`settings_cache.go` 7 处缓存 `EvalCtx` 留待 Package 3/4 统一收口）
- **问题根因与代码定位**：
  1. `pkg/contract/contract.go:299-301,616-696`、`pkg/gateway/encode.go:35-262`、`pkg/gateway/decode.go:110-156`、`pkg/crypto/crypto.go:308-344`：`FieldsOf(desc)` 无缓存；响应热路径无条件 `proto.Clone`、递归遍历描述符树并可能做二次 JSON 反序列化/重序列化；请求解码走 `io.ReadAll` → `map[string]any` → `json.Marshal` → `protojson.Unmarshal` 三趟转换；`MaskStruct` 每请求逐字段无缓存反射。
  2. `services/gateway/internal/handler/contract_runtime.go:101-294` & `pkg/httputil/httputil.go:78-151`：`LookupRoute(r)` 未写入 `r.Context()`，被下游中间件重复调用 9 次；`ExtractClientIP` 每请求重新 `net.ParseCIDR`（常规 GET 2 次、写请求 3–4 次、5xx 5 次，未配可信代理时为 0 次）。
  3. `pkg/errorlog/errorlog.go:164,219,304,318`、`pkg/auditlog/auditlog.go:622-633`、`services/gateway/internal/handler/access_log.go:249`、`pkg/logpipeline/pipeline.go:90-98`：`ErrorLogMiddleware` 判断 `r.Body != nil` 导致 100% GET 也执行 `CaptureRequestBody`；`AuditMiddleware` 因 `tenantID == tenant.DefaultTenantID` 对所有默认租户写请求额外执行第 4 趟 `extractIdentityFromJSON`（`AuditMiddleware` 的 `cfg.scopedKeys` 已预构建，逐次重建 `buildScopedKeySet` 的是 `access_log.go:249` 与 `errorlog.go:164,304,318`）；`MemoryRecorder` 满 1000 条后每次写入在互斥锁内 `copy` 搬移 999 个元素。
  4. `pkg/ratelimit/ratelimit.go:204-350` 与全库 `EvalCtx`：`Limiter.Allow` 每次抢全局排他锁，内存降级同步清理高达 5 万条目阻塞请求；全库共 14 处生产 `EvalCtx` 每次发送完整 Lua 文本——`pkg/` 4 文件 5 处（`pkg/ratelimit/ratelimit.go` 1 处、`pkg/lock/lock.go:172,198` 2 处、`pkg/jwt/jwt.go:448` 1 处、`pkg/captcha/captcha.go:181` 1 处）+ `services/` 非缓存 2 处（`services/auth/internal/logic/loginprotector.go:158`、`services/system/internal/mail/diagnostic.go:427` 与 `mail/resolver.go:38`）+ 缓存 7 处（`services/system/internal/server/dict_cache.go` 2 处、`setting_doc_cache.go` 3 处、`settings_cache.go` 2 处）。
- **改造清单**：
  - [x] `sync.Map` 缓存 `contract.FieldsOf(desc)`（返回值保持只读）与 `crypto.MaskStruct` 编译计划（含互递归不动点收敛、运行时循环指针 `visited` 守卫与 `TypeNeedsMask`）；`encode.go` 按运行时真实 `Descriptor` 缓存 `responseDescPlan`（拆分 `hasMask` / `hasForbidden` / `hasJSONOverride`：`!hasMask` 跳过 `proto.Clone`，`hasForbidden` 保留只读遍历守卫，`!hasJSONOverride` 跳过二次 JSON 重写，`maskAnyVO` 无脱敏标签跳过值拷贝）；`decode.go` 改为基于 `messageLookupCache` 的单趟流式 JSON 解码直写 `protoreflect.Message`。
  - [x] `GovernanceMiddleware` 将 3 态路由查找结果（`runtime`/`route`/`found`）与已解析 Client IP 注入 `r.Context()` 供下游复用；`pkg/httputil` 导出 `ParseTrustedCIDRs`/`ExtractClientIPWithNets`/`WithClientIP`/`ClientIPFromContext` 并跳过 `http.NoBody`；`ContractRuntime` 维护 `slices.Equal` 变更感知 `TrustedProxyCIDRs` 网段缓存。
  - [x] `ErrorLogMiddleware` 跳过 `GET`/`HEAD`、`r.Body == http.NoBody` 与 `r.ContentLength == 0` 采样并预构建敏感键集与代理网段；`AuditMiddleware` 移除 `json.Valid` 双重扫描、使用 `atomic.Pointer` 全局敏感键 + ASCII 快路径 `normalizeKey` + 预构建 `SensitiveKeySet`，并仅在 `claims == nil` 时于单趟 JSON 解码中补充身份；`access_log.go` 复用预构建 `gatewaySensitiveKeySet` 与 `ClientIPFromContext`；`MemoryRecorder` 改为 O(1) `head` 环形缓冲。
  - [x] `pkg/ratelimit` 用 `atomic.Pointer[limiterConfigSnapshot]` 实现 `Allow`/`Config` 无锁快路径、限制内存周期清理单次步长（`64`，容量压力时全清过期）并预解析 `DefaultKeyExtractorWithTrustedCIDRs`；全部 **7 处非缓存 `EvalCtx`**（`ratelimit`/`lock`×2/`jwt`/`captcha`/`auth/loginprotector`/`system/mail`）迁移至 `zeroredis.NewScript` + `ScriptRunCtx`（`EVALSHA`），**7 处缓存 `EvalCtx` 留待 Package 3/4**。
- **验收标准**：`.\scripts\check.ps1 -Target pkg`、`gateway`、`auth`、`system` 全绿；新增基准测试对比 `FieldsOf`/路由查找/`Allow` 耗时与堆分配显著下降。
- **实测验收结果（Package 2）**：
  - 基准测试（Windows amd64 / Core i5-14600KF）：
    - `BenchmarkFieldsOf`：`6.428 ns/op, 0 B/op, 0 allocs/op`
    - `BenchmarkMaskStruct`：`plain` `8.147 ns/op, 0 B/op, 0 allocs/op`；`masked` `188.3 ns/op, 88 B/op, 3 allocs/op`
    - `BenchmarkGatewayEncodeDecode`：`9802 ns/op, 10330 B/op, 86 allocs/op`
    - `BenchmarkLookupRoute`：`uncached_param` `100.3 ns/op, 48 B/op, 1 allocs/op` → `governance_cached` `13.92 ns/op, 0 B/op, 0 allocs/op`
    - `BenchmarkRateLimiterAllow`：`disabled_lockfree` `7.021 ns/op, 0 B/op, 0 allocs/op`；`memory_hit` `56.94 ns/op, 48 B/op, 1 allocs/op`
  - 门禁验证：`.\scripts\check.ps1 -Target all`（全仓 10 模块 + 全部契约/Protobuf/日志/架构红线门禁）全绿，且 `pkg`、`gateway`、`auth`、`system` `-Race` 全通过；`git grep EvalCtx` 核验仅余 3 个缓存文件共 7 处调用点。

---

### `PERF-BE-06` PostgreSQL 索引清理与补齐迁移 `000035` + 索引失效查询改造

- **优先级 / 波次 / 依赖**：P0 / Wave 2 / 依赖 `PERF-BE-03` / 状态：`[x]`（除 `dict_cache.go` 负缓存留待 Package 3/4 外全部完成）
- **问题根因与代码定位**：
  1. `deploy/sql/postgresql/migrations/000001_base_schema.up.sql`（及 `000023`、`000026`、`000027`、`000030`、`000034`）：全库净剩 **46 个**有孪生标准约束/索引的 `*_padspace`（`rtrim(tenant_id)`）冗余唯一索引（另有 3 个无孪生 `rtrim` 唯一部分索引：`uq_c_asset_entry_payment_source` `000026:90`、`uq_c_card_hash_live` `000027:37`、**`uq_c_settlement_entry_active` `000034:98`**，合计 49 个 `rtrim` 索引）、13 个低基数单列 `idx_*_is_deleted` 索引以及 `blade_log_usual` 上冗余的 `idx_log_usual_tenant_time` 与 `idx_log_usual_level`（净可删冗余索引合计 **61 个** = `46 + 13 + 2`）。
  2. 索引失效查询：
     - `services/auth/internal/logic/tokenlogic.go:180` & `email_flow.go:39-57`：使用 `rtrim(account) = ?` 导致 `blade_user(tenant_id, account)` 索引失效（叠加 `OR id IN (...)` 子查询）。
     - `services/resource/internal/server/storage.go:174-185`：按 `(tenant_id, name)` 查 `blade_attach` 但缺少该索引（仅有 `(tenant_id, original_name)`）。
     - `services/system/internal/server/dict.go:96` & `dict_cache.go:115-116`：`code COLLATE "C" = ?` 无法命中 `blade_ci_ai` 索引，且无空值负缓存导致单次未知字典因 `total == 0` 早退触发 **2 次**全扫（仅字典组 > 500 行不缓存且 `total > 0` 时 3 次）。
     - `services/desk/internal/server/inbox.go:674-691`：`queryInboxSummary` 未在 `WHERE` 限定状态无法命中部分索引 `ix_desk_inbox_unread`，且同时统计 `unread_count`（`is_read = false`）与 `open_action_count`（`action_status = 'OPEN'`）。
  3. 缺失复合/部分索引：后台轮询表 `blade_vpn_subscription`（发放与取消）、`blade_commerce_fulfillment_task`、`blade_mq_outbox`、`blade_commerce_recharge_order`/`payment_order`/`payment_refund`；核心列表与对账表 `blade_commerce_order`、`blade_commerce_payment_order`、`blade_commerce_payment_refund`（注：审核队列已存在 `ix_c_payment_refund_review` 与 `ix_c_payment_refund_manual_confirm` 切勿重复建）、`blade_commerce_card`、`blade_user`、`blade_ai_prompt`、`blade_commerce_direct_purchase`。
- **改造清单**：
  - [x] **战略语义决策（用户已确认）**：正式放弃历史 MySQL PAD SPACE 尾随空格防撞与登录兼容语义；`000035` 迁移先清洗存量数据尾随空格，再删 46 个 `*_padspace` 与代码去除 `rtrim(account)`。
  - [x] 新增 `deploy/sql/postgresql/migrations/000035_performance_indexes_and_cleanup.up.sql`（及对应 `.down.sql`）：
    - 清洗 39 表 59 列（含 `blade_user.account`、`blade_oss.active_tenant` 加 `IS NOT NULL`）尾随空格；`DROP INDEX IF EXISTS` 清理 **46 个** `*_padspace`（对 3 个无孪生 `rtrim` 唯一部分索引 **`uq_c_card_hash_live`、`uq_c_asset_entry_payment_source`、`uq_c_settlement_entry_active`** 先新建不带 `rtrim` 的标准 `tenant_id` 部分唯一索引再删旧索引并重命名，并同步 `persistence/store.go:394,398` SQLite 测试建表 DDL）、13 个 `idx_*_is_deleted`、`idx_log_usual_tenant_time`、`idx_log_usual_level`（净删 **61 个**，保留 `RequiredLogIndexes` 8 项）。
    - 补建 `blade_attach(tenant_id, name) WHERE is_deleted = 0`、`blade_dict(code COLLATE "C", sort, id) WHERE is_deleted = 0`、`blade_desk_inbox(tenant_id, recipient_user_id, create_time DESC, id DESC) WHERE is_deleted = 0 AND action_status = 'OPEN'`、`blade_ai_prompt(tenant_id, update_time DESC, id DESC) WHERE is_deleted = 0`、`blade_user(tenant_id, id DESC) WHERE is_deleted = 0` 与 `(tenant_id, dept_id, id DESC) WHERE is_deleted = 0`。
    - 补建/替换后台队列部分索引：`blade_mq_outbox(next_retry_at, id) WHERE status = 0`、`blade_commerce_fulfillment_task(tenant_id, next_attempt, id) WHERE next_attempt IS NOT NULL`、支付 3 张队列表补前导 `tenant_id`（`recharge_order` 补 `is_deleted = 0`）、`blade_vpn_subscription` 增加 `cancel_next_attempt` 列并回填（`cancel_state = 1 AND next_attempt IS NOT NULL AND status = 5`），补建发放/取消部分索引并全量迁移 `cancel_lifecycle.go` 与 VPN 测试用例。
    - 补建商城列表与对账复合索引：`blade_commerce_order(tenant_id, completed_time DESC, id DESC) WHERE is_deleted = 0`、`blade_commerce_payment_order(tenant_id, merchant_id, paid_at, id) WHERE state = 'PAID'`、`blade_commerce_payment_refund` 对账 `(tenant_id, merchant_id, refunded_at, id) WHERE state = 'SUCCEEDED'` 与通用/按支付单查询索引（保留既有 `ix_c_payment_refund_review`/`ix_c_payment_refund_manual_confirm`）、`blade_commerce_card(tenant_id, status, id DESC) WHERE is_deleted = 0` / `(tenant_id, id DESC) WHERE is_deleted = 0`、`blade_commerce_direct_purchase` 回退告警部分索引。
  - [x] **强耦合门禁与测试同步**：刷新 `services/commerce/internal/schema/postgres_manifest.json`；同步更新 `pkg/migration/postgresql_baseline_integration_test.go` 与 `services/auth/internal/server/postgres_integration_test.go`，并新增 `scripts/internal/migrateverify/performance_indexes_000035_test.go`。
  - [x] 修改 `tokenlogic.go`/`email_flow.go` 去除 `rtrim(account)` 并拆分 `OR`；`inbox.go` `queryInboxSummary` 拆分为 `unread`（命中 `ix_desk_inbox_unread`）与 `OPEN`（命中 `ix_desk_inbox_open_recipient`）两次索引只读计数。（注：`dict_cache.go` 负缓存按计划留待 Package 3/4 统一收口。）
- **验收标准**：在真实 PostgreSQL 执行 `scripts/cmd/migrate` 验证空库初始化 + `000034 -> 000035` 增量升级、`VerifyPostgreSQLArchitectureRedlines`、`VerifyLogIndexesExist` 及 `commerce` schema 校验全通过；`.\scripts\check.ps1 -Target all` 全绿。
- **实测验收结果（Package 2）**：在隔离 PostgreSQL 18（`deploy/docker-compose/testing.yml`）验证：`scripts/cmd/migrate` 空库全量（`000001`–`000035` + 4 个 River Schema + 零架构红线）通过；`TestPerformanceIndexesMigration_000035_PostgreSQLUpgradeAndCleanup`（`000034 -> 000035` 尾随空格清洗与 VPN `cancel_next_attempt` 回填）、`TestPostgreSQLBaseline`、`TestPostgreSQLCommerceMigrationAndReadiness`、`TestIntegration_AuthPostgreSQL`（7 子用例）及 `TestPostgreSQLVPN*` 全绿；`EXPLAIN (ANALYZE, BUFFERS)` 抽检确认 `idx_dict_code_c_sort_id`、`ix_desk_inbox_unread`、`ix_desk_inbox_open_recipient`、`idx_vpn_sub_cancel_due`、`ix_attach_tenant_file_name`、`ix_c_payment_refund_tenant_list` 均走索引扫描；`.\scripts\check.ps1 -Target all` 全仓 10 模块 + 全部契约/日志/架构门禁通过。

---

### `PERF-BE-07` VPN / AI / Settings 读热路径与连接池治理

- **优先级 / 波次 / 依赖**：P1 / Wave 2 / 依赖 `PERF-BE-01, PERF-BE-04A` / 状态：`[x]`
- **问题根因与代码定位**：
  1. `services/vpn/internal/server/subscription_worker.go:44-85,248`、`direct_renewal.go:42`、`subscription_change.go:19`、`operations.go:423`、`config/config.go:21-46` & `cmd/api/main.go:82-120`：发放、流量重置、取消三大队列在单协程内串行运行（单面板卡顿阻塞全部租户）；**首次派发/排队态、改配与管理员操作派发**写入前实时调 `GET /api/system`（`panel.Version`）探活（流量重置、取消补偿与发放重试态不调用）；且 `services/vpn` 当前尚未接入 `pkg/redis`。
  2. `services/vpn/internal/server/subscription_views.go:20-270` & `panel_registry.go:241-282`：`GetMySubscriptionLink` 零缓存（2 RPC + 3 DB + 1 实时 Marzban）；`ListMySubscriptions` 在 `REPEATABLE READ` 事务内跑 11 条串行 SQL（含读 `blade_vpn_account` 与返回 `active`/`pendingDown`/`cycle` 三条完整实体行）；`resolvePanel` 每次查 DB；`panelRegistry.client()` 仅在**冷启动或面板 `Revision` 变更未命中时**持全局 `registry.mu` 锁读磁盘 CA 与系统证书池并阻塞其他面板。
  3. `services/vpn/internal/marzban/client.go:129-232` & `manage.go:190`：克隆 `http.DefaultTransport` 保持 `MaxIdleConnsPerHost = 2`；`c.gate` 仅护 `accessToken()`/`invalidate()`（未包裹普通业务 HTTP 请求，仅 Token 过期触发 `c.login` 时持槽阻塞并发，有效期内仍有排他锁争用）。
  4. `services/ai/internal/server/aiserver.go:435-481,1523-1609` & `svc/servicecontext.go:18-25,51-55`：`InitRedis` 返回值被丢弃，**`ServiceContext` 结构体当前并无 `Redis` 字段**（全服务零使用）；`RenderPrompt` 每次全权鉴权 + 拉取草稿 TOAST `TEXT` 列 + 重跑不可变版本的双趟正则校验；`ListPrompts` 最高一次拉取 32 MB+（中文可达 96 MB+）未使用的 TOAST 列且无排序覆盖索引。
  5. `pkg/settings/client.go:61-103`、`services/auth/internal/logic/settings_policy.go:153,176-187`、`services/system/internal/server/setting_doc.go:1284-1323`、`services/auth/internal/logic/email.go:128-143`、`services/auth/internal/logic/loginprotector.go:118-219`：`LoginProtector` 经 `auth/settings_policy.go:153` 直接调 `SettingsRPC` 绕开 `pkg/settings.Client`，导致失败登录重复发 2–3 次相同 RPC、`UnlockAccounts` 循环 N 次 RPC；`GetPublicSiteConfig` 先查 PG 再查 Redis；`GetEmailLoginConfig`（接入 System `MailClient` 模式）每页加载均跑 2 RPC + `db.PingContext`。
- **改造清单**：
  - [x] `vpn`：**前置先为 `services/vpn` 补齐可选 `pkgredis.Config` 初始化及 Nacos 模板**；拆分为 3 个独立 Worker 协程（可控面板并发度，核验同账户并发写 Marzban 的幂等保护）；`panel_ver`（短 TTL 30s，不得影响 `panels.go:334` 主动探活）与 `blade_vpn_panel` `panel_meta` 接入 `pkg/cache` 纯 L2 + Monotonic Revision（仅存非敏感元数据/密文原文）；`GetMySubscriptionLink` 接入 `pkg/cache` 纯 L2 + `EncryptedCodec`（Key-scoped AAD）+ Generation 写栅栏 + `ErrNotFound` 负缓存（置于 `ReadAuthoritative` 总开关、鉴权与 `status=="active"` 校验之后，账户停用/重置/改配/取消/换面板时清缓存）；`mySubscriptionSummary` 合并聚合项后压至 **4–5 条 SQL**；`marzban.Client` 设置 `MaxIdleConnsPerHost: 64`、`MaxConnsPerHost: 64`，`accessToken` 改用 `RWMutex` + `singleflight` 保护（保留 30s `nextLogin` 冷却、指针比对失效语义与单请求 `ctx` 取消隔离）。
  - [x] `ai`：**在 `services/ai/internal/svc/servicecontext.go` 新增 `Redis` 字段**（或使用 `pkg/redis.GetRedis()`）；基于 `pkg/cache` 接入：`prompt_meta` 走纯 L2 + Generation/Revision（`Publish`/`Disable`/`Rollback`/`Delete` 精确失效）+ `ErrNotFound` 负缓存，不可变 `prompt_ver` 走 **Opt-in `LocalL1TTL`（5–10m）+ L2（30m）**；编译后模板 AST/变量定义归入 L0 进程内有界 LRU；`ListPrompts` 与 `RenderPrompt` 显式 `.Select(...)` 排除不需要的大文本字段。
  - [x] `settings`/`auth`：**按已确认安全原则，暂不给 `pkg/settings.Client` 与 `auth/settings_policy.go` 加客户端 L1（保持安全开关写后 0 延迟跨副本可见）**，改为合并 `LoginProtector`/`UnlockAccounts` 单次动作重复 RPC 并依赖 `system` 纯 L2 共享 Redis；`GetPublicSiteConfig` 接入 `pkg/cache` 纯 L2 `tenant_active` + Generation + `ErrNotFound` 负缓存（停用/删除失效）；`GetEmailLoginConfig` 接入 `pkg/cache` 纯 L2（15–30s）并移除逐请求 `db.PingContext`。
- **验收标准**：`.\scripts\check.ps1 -Target vpn`、`ai`、`pkg`、`auth`、`system` 全绿；单测验证 `RenderPrompt` 热命中 0 DB 查询、`ListPrompts` 不返回大字段、`mySubscriptionSummary` ≤ 5 条 SQL、`sub_link` 加密存储且停用即失效、`LoginProtector` 单次登录仅发 1 次策略 RPC。
- **实测验收结果（Wave 2）**：
  - 安全与红线核查：`pkg/settings` 零改动（无客户端 L1）；`vpn` `sub_link` 采用 `EncryptedCodec` + `BindKeyAAD: true`（缺密钥环时严格 Fail-Closed 绕过缓存不落明文），置于 `ReadAuthoritative` 鉴权与 `active` 校验之后。
  - 独立 `-Race` 门禁验证：`.\scripts\check.ps1 -Target vpn -Race` **PASS**（`13.48s` / 总计 `27s`）、`.\scripts\check.ps1 -Target ai -Race` **PASS**（`12.41s` / 总计 `26s`）、`.\scripts\check.ps1 -Target auth -Race` **PASS**（`180.39s` / 总计 `3m15s`），全部单测（含 `RenderPrompt` 0 DB、`ListPrompts` 裁剪、`mySubscriptionSummary` ≤ 5 SQL、`sub_link` 加密失效与 `LoginProtector` 1 次策略 RPC）通过。

---

### `PERF-BE-08` 内存泄漏封顶与基础设施连接池收口

- **优先级 / 波次 / 依赖**：P1 / Wave 3 / 依赖 `PERF-BE-04, PERF-BE-05` / 状态：`[x]`
- **问题根因与代码定位**：
  - `pkg/lock/lock.go:76-246` + `pkg/middleware/idempotent.go:55`（内存锁永不清理）；`services/auth/internal/svc/login_store.go:18-104`（Redis 正常也写入本地无界 Map）。*(注：`pkg/cache` 内存封顶与 `hasLocalEntries` 0 锁快路径已前移至 `PERF-BE-04A`；网关 `PermCache` 与 `ParamCache` 去 `SCAN` 切换 Epoch 已前移至 `PERF-BE-04`。)*
  - `pkg/httpclient/httpclient.go:106,158-302`、`pkg/oss/s3.go:67-75,171`、`pkg/rpc/machine_auth.go:148-151`（已有缓存+`singleflight`，实际并发压力偏低，属规范收口项）、`pkg/mail/resend.go:282-305`、`services/commerce/internal/payment/channel/http.go:58`、`alipay.go:83-88`、`services/commerce/internal/payment/recharge/confirmation.go:77-105`：`MaxIdleConnsPerHost` 普遍缺失（默认 `2`）、`httpclient` `MaxRetries=0` 仍 `io.ReadAll`、404 未排空 Body、`ResendProvider` 每封邮件新建禁用复用 Transport；支付渠道每次请求重解析 RSA PEM 且伪造回调（`confirmation.go:77-105`）无上限遍历历史凭据版本。
  - `pkg/sse/sse.go:102-228`（无租户/用户二级索引、`O(R×C)` 扇出扫描与重复序列化）、`pkg/job/river.go:531-550`（每次事务插入新建 `river.Client`）、`pkg/breaker/breaker.go:99-193`（每 RPC 2 次排他锁）、`pkg/rpc/rpc.go:413-435`（`Unavailable` 零退避重试，生产 5 上游均配置 `MaxRetries: 2`）、`pkg/discovery/resolver.go:131-150`（每目标空闲 1s 协程）、`pkg/metrics/metrics.go:795-798`、`pkg/validator/validator.go:62-191`、`pkg/database/audit.go:93-135`、`pkg/middleware/auth.go:36-58`。
- **改造清单**：
  - [x] `pkg/lock`、`LoginFailureStore` 内存存储增加容量上限（如 50k）与过期清扫：其中 **`memLocks` 满容时严禁 LRU 淘汰未过期活跃持有锁**（先扫过期条目，仍满则 fail-closed 拒绝新锁）；`LoginFailureStore` 健康 Redis 且无降级残留时不写本地 Map。
  - [x] 统一配置 `MaxIdleConnsPerHost: 64`（含 `machine_auth.go` 规范收口）；`httpclient` 仅在 `MaxRetries > 0` 时缓冲请求体并为 `DoJSON` 加 `io.LimitReader`；`ResendProvider` 复用 Transport 时保留 `SafeDialContext` SSRF 防护与 `DialOptions`/`serverName` 隔离；支付 RSA 解析结果与非可变配置按版本有界缓存（归入 L0 豁免），**严禁跨并发 `Checkout` 复用可变 `*alipay.Client`**（因其 `NotifyUrl`/`ReturnUrl` 为可变字段），伪造回调限制历史版本遍历窗口或快速验签失败。
  - [x] `pkg/sse` 维护 `byTenant`/`byUser` 索引与预编码广播帧；`pkg/job/river.go` 按 4 个 `schema` 用 `sync.Map` 缓存 insert-only client（归入 L0 豁免，避免以 `*sql.DB` 为 key 泄漏连接引用）；`pkg/breaker` 闭态原子快路径 `RecordSuccess` **必须校验 `state == StateClosed && consecutiveFailures == 0`**（偶发失败后仍须加锁清零）；`ClientResilienceInterceptor` 增加 15–50ms 抖动退避；按需收敛 `metrics`/`validator`/`audit`/`discovery` 小微开销。
- **验收标准**：`.\scripts\check.ps1 -Target pkg`、`gateway`、`auth`、`commerce` `-Race` 全绿；压测验证百万随机 Key 写入本地锁/防暴破 Map 内存稳定封顶，且 `memLocks` 满容不踢活跃锁。
- **实测验收结果（Wave 3）**：
  - 安全与容量红线核查：`pkg/lock` 封顶 `50000` 且满容扫过期后仍满返回 `ErrMemoryLockCapacityExceeded`（不踢活跃锁）；`LoginFailureStore` 封顶 `50000` 且健康 Redis 无降级残留时不写本地 Map（百万 Key 压测稳定封顶）；`aliAdapter.Checkout` 每请求构造独立签名器；`Notify` 凭据扫描窗口收敛至最近 3 个版本；`pkg/job/river.go` 仅按 4 个 `schema` 缓存 insert-only 客户端；`pkg/breaker` 闭态快路径校验 `StateClosed && consecutiveFailures == 0`；`pkg/mail/resend.go` 与 `pkg/oss/s3.go` 保持 `SafeDialContext` SSRF 防护与 `MaxIdleConnsPerHost: 64`。
  - 独立 `-Race` 门禁验证：`.\scripts\check.ps1 -Target pkg -Race` **PASS**（`22.32s` / 总计 `38s`）、`.\scripts\check.ps1 -Target auth -Race` **PASS**（`184.26s` / 总计 `3m19s`）、`.\scripts\check.ps1 -Target commerce -Race` **PASS**（`33.19s` / 总计 `49s`）、`.\scripts\check.ps1 -Target gateway -Race` **PASS**（`119.86s` / 总计 `2m17s`）。

---

### `PERF-BE-09` 全表扫描、大数据量 N+1 与高频后台补偿彻底收敛

- **优先级 / 波次 / 依赖**：P1 / Wave 3 / 依赖 `PERF-BE-04A, PERF-BE-06` / 状态：`[x]`
- **问题根因与代码定位**：
  - `system`：`notification_recipients.go:162-182` & `role.go:216-233` 全租户拉用户拆 CSV `role_id`；`report.go:24-60` 拉 5001 条全字段用户计数；`servicecontext.go:202-339` 审计/错误日志 MQ 单条入库；`region.go:18-81` 无缓存无分页拉地区表。
  - `commerce`：`asset/directory.go:148-270`（`ListUserAccounts` 全翻用户目录、`SyncUserAccounts` 60s 无水位全同步）；`reconciliation/reconciliation.go:46-321`（8s `REPEATABLE READ` 内 N+1 风暴）；`payment/recharge/reconcile.go:96-434`（每小时对 7 天订单 168× 逐笔外调仅限 `Allinpay`/`Epay`/`EpayV2` 渠道，官方渠道每小时重拉最近 2 天账单并逐行 3 表 JOIN）；`order/order.go:729-1003`（4 相关 `EXISTS` + 交付 N+1 查卡）；`catalog/catalog.go:968-1170` & `health.go:221-389`（`OnlyRedeemable` 全表加串行 RPC、双倍价格子查询）；`inventory/read.go:174-205`（全卡表 `LEFT JOIN` + 26 列含宽文本 `GROUP BY`）；`direct_fulfill.go:57-81`（无界协程）；`notifier.go:435-494`（每 2 分钟逐行调两服务 RPC）。
  - `vpn`：`accounts.go:211,243-438`（无 `LIMIT` 全拉仅在 `includeSummary || (filterStatus != "" && != "all")` 时触发；单面板内 50 人/批串行调 Marzban 撞 10s 硬顶）& `subscription_views.go:280-307`（N+1 `currentRenewalTraffic`）。
  - `desk` / `auth`：`desk/inbox.go:114-160`（循环逐条插通知以收集 `RowsAffected` 驱动 SSE 去重）；`auth/email.go:165-205`（租户级 DB 热行限流）；临时表过期清理边界：`blade_auth_browser_session`/`blade_auth_session_consumed`/`blade_auth_email_flow` **已有** River 定期清理，确实缺失清理的是 **`blade_auth_email_code`、`blade_auth_email_rate`、`blade_report_design_session`、`blade_desk_inbox`** 4 张表。
- **改造清单**：
  - [x] `system`：基于 PG `string_to_array` GIN（兼容 SQLite 单测方言并归一化 CSV 空格，`000037` 同步清洗 `blade_user.role_id` 残留空白并补齐 `idx_user_tenant_update_time_id` 增量部分索引）下推通知接收人与删角色判定；`ListCommerceUsers` 下推 `updated_after_unix_ms` 与服务端 `server_time_unix_ms`；月报改 SQL `GROUP BY` 并**保留 `report.go:39-41` 超 5000 行返回 `codes.ResourceExhausted` 契约**；审计/错误日志消费接入微批缓冲（100 条或 200ms `CreateInBatches`，须先落盘成功再返回 `nil` 允许 MQ `XAck` + 支持停机 flush，并按租户分组或显式 `WithCrossTenant` 防 `ErrCrossTenantWrite`）；地区树接入 `pkg/cache` Opt-in 短 L1（`5s`）+ L2（`30m`）+ Scope Epoch（`MaxValueBytes: 2 MiB`，`SaveRegion`/`DeleteRegions` 触发 `InvalidateScope("global")`）与分页。
  - [x] `commerce`：`ListUserAccounts` 优化**必须保留虚拟 0 积分活跃账户、未记账账户实时 `user.GetDeptId()` DataScope 过滤及 `Keyword` 检索语义**，`SyncUserAccounts` 下推 `UpdatedAfterUnixMs` 增量水位并接入 `commerce:user_sync` 纯 L2 Redis 共享水位（5s 重叠窗口 + 30 分钟全量兜底 + `50000` 本地快照上限）；支付对账 `reconciled_at` 仅对 `Allinpay`/`Epay`/`EpayV2` 等通道做初次即时对账 + 低频（如每日）复核（`000037` 重建 `ix_c_payment_order_reconcile_recheck` 与 `ix_c_payment_refund_reconcile_recheck` 列序为 `(tenant_id, merchant_id, paid_at/refunded_at, reconciled_at, id)`，同步刷新 `postgres_manifest.json`），账单批量查 `IN (...)`；`reconciliation.Check` 改集合 SQL 校验；`order.List`/`Delivery`、`catalog`、`inventory.ListSKUOptions` 消除 N+1 与宽字段 `GROUP BY`；`OnlyRedeemable` 改批量 VPN 资格校验 RPC；`triggerDirectPurchaseAsync` 改有界协程池；退款通知补偿单次查接收人并按时间戳去重。
  - [x] `vpn` / `desk` / `auth`：`accountSubscriptions` 批量查流量，账号列表异步同步快照或仅按当前页查面板；`desk/inbox.go` `SendTargetedNotification` 在 PG 下改用 **`INSERT ... ON CONFLICT DO NOTHING RETURNING id, recipient_user_id`**（严禁直改丢失插入判定的 `CreateInBatches`，确保不破坏 `deliveredRecipients` SSE 去重与 `DeliveredUserIds` 返回）；邮件限流迁 Redis 主导（保留 `email_flow.go:453` 绑定成功后主动释放收件人窗口语义）；为缺失清理的 **4 表**（`blade_auth_email_code`、`blade_auth_email_rate`、`blade_report_design_session`、`blade_desk_inbox`）补建清理 River 任务——**前置依赖**：先为 `blade_auth_email_code` 与 `blade_auth_email_rate` 补建 `expires_at` 索引，`blade_desk_inbox` 清理须排除未读及 `OPEN` 待办。
- **验收标准**：`.\scripts\check.ps1 -Target system`、`commerce`、`vpn`、`desk`、`auth` 全绿；核心列表/对账/补偿接口增加 SQL 次数上限与大样本回归单测。
- **实测验收结果（Wave 3 + P0/P1/P2 收口修复）**：
  - 契约与迁移验证（隔离 PostgreSQL 18 `deploy/docker-compose/testing.yml`）：`000037_be09_index_and_role_whitespace_fix` 零外键/CHECK/触发器/生成列/`CONCURRENTLY`，同步刷新 `services/commerce/internal/schema/postgres_manifest.json`（仅 `blade_commerce_payment_order` 与 `blade_commerce_payment_refund` 哈希变更）；`TestBE09Migration_000037`（`upgrade_000036_to_000037_and_rollback` + `fresh_and_production_sql_explain` 全部 8 项生产 SQL `EXPLAIN (FORMAT JSON)` 命中索引，含 `system_commerce_users_incremental` 命中 `idx_user_tenant_update_time_id`）、`TestBE09Migration_000036`、`TestPerformanceIndexesMigration_000035`、`TestPostgreSQLBaseline`（`pkg/migration`）、`TestPostgreSQLCommerceMigrationAndReadiness`（`services/commerce/internal/schema`）以及 `scripts/cmd/migrate`（`000001`–`000037` + 4 个 River Schema + 零红线）全部 **PASS**。
  - P0/P1/P2 收口专项回归（`-race`）：① `pkg/rpc` 退避取消熔断器归因修复、`pkg/httpclient`/`pkg/nacosv3`/`pkg/jwt` 复用连接池；② `commerce/payment/channel` `sdkOnce` 惰性零构造与 16 并发初始化、`gateway` 清零 `DeleteByPrefix` 与 `NextPart` 超限归类、`auth`/`gateway` 改绑邮箱失效契约注释；③ `ListCommerceUsers` 增量水位 Proto/服务端下推、`SyncUserAccounts` 共享 Redis 水位跨副本增量与 30m 兜底、`region` 缓存上限调优至 `2 MiB`。
  - 独立 `-Race` 与全仓总验收：`.\scripts\check.ps1 -Target system -Race`（`1m14s`）、`commerce -Race`（`49s`）、`vpn -Race`（`27s`）、`desk -Race`（`22s`）、`auth -Race`（`3m19s`）以及全仓 `.\scripts\check.ps1 -Target all`（`2m45s`，10 模块 + `scripts` + Protobuf + 3 项契约门禁 + `check-logging` 473 文件 0 违规 + `check-arch` 555 文件 0 违规）全部 **PASS**；`git grep EvalCtx` 与 `git grep DeleteByPrefix` 生产代码均 **0 命中**。

---

### `PERF-BE-10` 大文件/导入导出流式化与锁外 I/O

- **优先级 / 波次 / 依赖**：P2 / Wave 3 / 依赖 `PERF-BE-02` / 状态：`[x]`
- **问题根因与代码定位**：
  - `services/resource/internal/server/resourceserver.go:54-79`、`file_content.go:38-100`、`commerce.go:70-237`、`pkg/oss/oss.go:32,326-346`、`pkg/oss/s3.go:104`：20 MB（`oss.DefaultMaxFileSize`）文件上传/下载多副本内存缓冲；`SignCommerceAsset` 与 `GetFile` 对同一私有下载先后全量读盘哈希两次（**`2×20 MB = 40 MB`** I/O）；`RegisterCommerceAsset`/`ValidateCommerceCover` 在 `FOR UPDATE` 事务内读存储；`GetFile` 在 `Purpose == commercePrivate && StorageConfigID > 0` 时查 3 次 `blade_oss`。
  - `services/gateway/internal/handler/system_handler.go:310-444` & `pkg/excel/excel.go:246-315`：用户导出将全部页攒进切片后再写响应；导入先全量 `io.ReadAll` + 全量 `[][]string` 解析，再循环发 N 次串行 `SaveUser` RPC。
- **改造清单**：
  - [x] `resource`：`SignCommerceAsset` 移除全量读盘 `objectDigest`（复用存储期已入库的 `content_sha256` 并在 `GetFile` 校验）；`RegisterCommerceAsset` 与 `ValidateCommerceCover` 将存储读取移出 `FOR UPDATE` 事务（进短事务后复核对象元信息或轻量 `Stat` 防与 `DeleteAttaches` 产生 TOCTOU）；`GetFile` 合并 3 次 `blade_oss` 查询为 1 次；大文件传输长远演进至预签名直传或 gRPC 流式读写（跨仓 `PERF-FE-03` 已定案由前端去二次全量下载、直信 `put-file` 回执，零后端 `HEAD` 协议改动）。
  - [x] `gateway` / `excel`：`handleExportUsers` 按页边拉边写入 `http.ResponseWriter` 流式输出（注意首行发送后分页失败无法回退 JSON 错误）；`excel.ImportCtx` 改为 `csv.NewReader` 逐行流式读取（配 `io.LimitReader`），`ExportCtx` 缓存列反射与行缓冲；`handleImportUsers` 改为批量 RPC 或有界并发池（保持“任一校验失败 0 写入”及保序错误收集）。
- **验收标准**：`.\scripts\check.ps1 -Target resource`、`gateway`、`pkg` 全绿；压测验证 20 MB 并发下载堆内存与磁盘读流量明显下降，用户万行导入导出耗时线性可控。
- **实测验收结果（Wave 3）**：
  - 流式与锁外校验核查：`SignCommerceAsset` 0 次额外读盘，`GetFile` 合并为 1 次 `blade_oss` 查询，`RegisterCommerceAsset`/`ValidateCommerceCover` 将读盘与哈希移出 `FOR UPDATE` 并保留 TOCTOU 复核；`handleExportUsers` 按页流式刷出，`handleImportUsers` 流式校验 + 8 并发池（任一失败 0 写入、错误行保序）；`pkg/oss` 与 `pkg/excel` 消除多副本 20 MB 堆缓冲并缓存列反射。
  - 独立 `-Race` 门禁验证：`.\scripts\check.ps1 -Target resource -Race` **PASS**（`11.15s` / 总计 `25s`）、`.\scripts\check.ps1 -Target gateway -Race` **PASS**（`119.86s` / 总计 `2m17s`）、`.\scripts\check.ps1 -Target pkg -Race` **PASS**（`22.32s` / 总计 `38s`）。

---

## 5. 已核实健康区域（无需重复排查）

- **River 后台连接池隔离**：`pkg/job/river.go` 与 `pkg/database/pgxpool.go` 已为后台任务创建独立有界 `*pgxpool.Pool`（`MaxConns=8`, `MinConns=1`），不挤占线上 API GORM 连接池。
- **GORM 租户与 DataScope 读路径**：`pkg/tenant/tenant.go:144-183` 与 `pkg/database/datascope.go:103-235` 查询回调仅读取 `stmt.Schema` 映射，无逐行反射开销。
- **网关契约请求工厂**：已核实生成代码（如 `services/gateway/internal/handler/system_contract_gen.go:451`）均已注入 `NewRequest`，`pkg/gateway/endpoint.go` 未退化至 `reflect.New`。
