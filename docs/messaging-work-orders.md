# go-blade 统一消息与实时推送系统重构工单规划

## 1. 文档元信息与评估基线

- **基线仓库**：`go-blade`
- **关联架构文档**：[ADR 0006: 统一消息触达中台与实时推送双平面架构](adr/0006-unified-messaging-and-realtime-push.md) · [技术设计方案](messaging-system-design.md)
- **关联前端工单文档**：`Saber/doc/guide/messaging-work-orders.md`（`MSG-FE-01` ~ `MSG-FE-07`）
- **预留关联需求编号**：`REQ-2026-061`（待评审确认后登记至 `Saber/doc/requirements-index.md`）
- **最新数据库迁移基线**：`deploy/sql/postgresql/migrations/000042_vpn_inbound_review.up.sql`（本次规划独占 **`000043` – `000046`**）
- **错误码号段基线**：`480xx` Prompt、`481xx` Tag、`482xx` Commerce、`483xx` Settings、`484xx` Mail、`485xx` Resource、`486xx` VPN（本次规划新建 `pkg/xerr/notification.go`，独占 **`48701` – `48714`**）
- **菜单主键 ID 基线**：最新为 `1123598815738681530`（`000039`）（本次规划菜单与按钮种子独占 **`1123598815738681540` – `1123598815738681559`**）

---

## 2. 全局红线与执行约束

1. **PostgreSQL 迁移硬性红线**：
   - 严禁修改 `000001`–`000042` 存量迁移原文件及校验和；全部结构变更通过新增 `000043`–`000046` 增量迁移（含 `.up.sql` 与 `.down.sql`）完成。
   - 全部新表严格遵守 **0 外键、0 业务 `CHECK` 约束、0 触发器/业务函数、0 `GENERATED STORED` 生成列**，条件唯一统一使用 PostgreSQL 部分唯一索引，列序统一为 `id → 核心业务字段 → tenant_id → 基础元数据`，必须通过 `VerifyPostgreSQLArchitectureRedlines`。
2. **契约优先与策略同步红线**：
   - 凡修改 `api/proto/**`（新增 `notification.proto`、扩展 `desk.proto` / `mail.proto` / `system.proto`），必须重新运行 `.\scripts\gen_proto.ps1`、`go run ./scripts/sync-rpc-policies.go -write`、`go run ./scripts/gen-gateway.go -write`、`go run ./scripts/gen-openapi.go -write`，并确保三项 `-check` 门禁全绿。
   - 修改 `deploy/rpc/policies.json` 后需先 `-dry-run` 再发布至 Nacos `BLADE_RPC`，并按回执清单滚动重启受影响服务。
3. **事务与外部 I/O 边界红线**：
   - `SendMail` 与 Webhook HTTP POST 等外部网络调用严禁放在数据库事务或锁内；必须通过 `Outbox` 或 `river_desk` 异步作业解耦（`auth` 验证码同步快道除外）。
   - Webhook 拨号强制接入 `pkg/httputil` 防 SSRF；凭据与带 Token 的完整 URL 强制 AES-256-GCM 加密存储，用后擦除明文切片。
4. **多租户与脱敏红线**：
   - 所有 MQ 广播消费必须强校验 `ev.TenantID != "" && ev.TenantID == msg.TenantID`；个人通知与支付状态帧严格调用 `SSEHub.SendToUser` 单播，绝不向全租户广播。
   - 投递流水、日志与事件载荷严禁记录验证码明文、商户私钥、卡密、Webhook Secret、完整邮箱原文或带 Token 的 URL。
5. **统一验收门禁**：
   - 每张工单完成后必须针对受影响模块执行：`.\scripts\check.ps1 -Target <module>`（关键并发/SSE/队列改动附加 `-Race`），确保 `gofmt`、`go vet`、`go test`、三项契约门禁、`check-logging` 及 `check-arch` 全绿；涉及 SQL 迁移的工单须在真实 PostgreSQL 上通过 `scripts/cmd/migrate` 验证。

---

## 3. 总排期与进度追踪看板

### 3.1 后端工单总览（`MSG-BE-01` ~ `MSG-BE-10`）

| 波次 | 工单 ID | 涉及模块/范围 | 优先级 | 前置依赖 | 状态 | 核心目标 |
| :--- | :--- | :--- | :---: | :---: | :---: | :--- |
| **Wave 1**<br>传输降耗与消除轮询 | `MSG-BE-01` | `pkg/sse`, `services/gateway`, `api/events` | P0 | 无 | [ ] | 统一实时流 `/blade-realtime/stream`（兼容旧路径）、30m/JWT 生命周期、25s 心跳、单用户连接上限、登出/禁用主动踢线 |
| | `MSG-BE-02` | `api/events`, `services/commerce`, `services/gateway` | P0 | `MSG-BE-01` | [ ] | 支付与直购状态变更 `Outbox → MQ → SSE` 精准单播，支撑消除收银台前端轮询 |
| | `MSG-BE-03` | `deploy/sql` (`000043`), `api/proto/desk`, `services/desk`, `services/gateway` | P0 | `MSG-BE-01` | [ ] | 收件箱 `sync_seq` 差量同步、公告读扩散已读表与水位线、`notice.deleted` 广播 |
| **Wave 2**<br>统一中台与邮件打通 | `MSG-BE-04` | `api/proto/notification`, `pkg/xerr`, `deploy/sql` (`000044`) | P0 | `MSG-BE-03` | [ ] | 定义 `notification.proto` 契约、错误码 `48701`–`48714` 与核心表迁移 `000044` |
| | `MSG-BE-05` | `api/proto/system`, `services/system`, `services/desk` | P0 | `MSG-BE-04` | [ ] | 统一通知接入引擎、幂等记录、`ResolveNotificationTargets`、多语言模板引擎与 `river_desk` 4 队列装配 |
| | `MSG-BE-06` | `pkg/mail`, `api/proto/mail`, `services/system`, `services/desk` | P0 | `MSG-BE-05` | [ ] | 站内 + 邮件双通道打通、强触达白名单、个人偏好与免打扰时段过滤、投递流水落库 |
| | `MSG-BE-07` | `services/commerce`, `services/desk` | P1 | `MSG-BE-06` | [ ] | `commerce` 切换至 `DispatchEvent`、兼容旧接口、收敛 24h 补偿扫描、投递流水留存清理 |
| **Wave 3**<br>多渠道扩展与治理 | `MSG-BE-08` | `deploy/sql` (`000045`), `services/desk`, `services/gateway` | P1 | `MSG-BE-06` | [ ] | 租户级 Webhook / IM 机器人（飞书/钉钉/企微/通用）、加密/防 SSRF/签名/诊断与异步投递 |
| | `MSG-BE-09` | `deploy/sql` (`000046`), `services/desk` | P2 | `MSG-BE-06` | [ ] | Redis 滑动窗口频控与邮件/Webhook Digest 摘要聚合桶 Worker |
| | `MSG-BE-10` | `pkg/metrics`, `services/desk`, `services/gateway` | P1 | `MSG-BE-06`, `MSG-BE-08` | [ ] | 投递审计查询、死信幂等重放、Prometheus 指标接入、真实 PG 迁移与多副本 E2E 收口 |

### 3.2 跨仓协同关联表（对应前端 `Saber` 工单）

| 前端工单 | 后端依赖工单 | 协同契约与联调要点 |
| :--- | :--- | :--- |
| `MSG-FE-01`（统一连接中心） | `MSG-BE-01` | 对接 `GET /blade-realtime/stream`（兼容旧路径）、`25s` 心跳、`session.revoked` 主动踢线帧 |
| `MSG-FE-02`（收银台去轮询） | `MSG-BE-02` | 消费 `payment.updated` 脱敏单播帧（`biz_type`/`biz_id`/`state`/`credit_state`/`order_id`），仅离线回退轮询 |
| `MSG-FE-03`（差量同步与公告已读） | `MSG-BE-03` | 对接 `GET /blade-desk/inbox/sync?after_seq=`、`POST /blade-desk/notice/read`、`read-all`、`unread-summary` 及 `notice.deleted` |
| `MSG-FE-04`（偏好与免打扰设置） | `MSG-BE-06` | 开放 `email_enabled`、`email_digest_mode`、`mandatory` 只读标记及 `/blade-notif/preferences/quiet-hours` |
| `MSG-FE-05`（消息模板中心） | `MSG-BE-04`, `MSG-BE-05` | 对接 `/blade-notif/template/*` 列表、覆写、预览与恢复默认 |
| `MSG-FE-06`（Webhook 通道页） | `MSG-BE-08` | 对接 `/blade-notif/webhook/*` 列表、只写密钥编辑、删除与在线诊断 |
| `MSG-FE-07`（投递审计与重放） | `MSG-BE-10` | 对接 `/blade-notif/delivery/*` 筛选详情与批量幂等重放 |

---

## 4. 逐单详细规格

### `MSG-BE-01` `pkg/sse` 与网关统一实时通道升级

- **优先级 / 波次 / 依赖**：P0 / Wave 1 / 无前置依赖 / 状态：`[ ]`
- **问题根因与代码定位**：
  1. `services/gateway/internal/handler/desk_handler.go:46-62`（`handleNoticeSSEStream`）：路径耦合公告域，且硬编码 `time.Now().Add(5 * time.Minute)` 强制断流重连。
  2. `pkg/sse/sse.go:116-374`：`Hub` 缺少 `bySession` 三级索引、无单用户并发连接上限、无主动踢线方法（`DisconnectUser`/`DisconnectSession`）；心跳固定 `15s`。
  3. `services/gateway/internal/handler/auth_handler.go`（`handleAcceptLogoutChallenge`）、`session_handler.go`（`handleBrowserSessionLogoutRoute`）与 `services/gateway/internal/svc/servicecontext.go:344`（`RegisterRBACCacheInvalidationSubscriber`）：登出/禁用/删用户/改密未联动主动断开在线 SSE 连接。
- **改造清单**：
  - [ ] `api/events/events.go` 新增 `TopicSessionRevoked = "blade.auth.session.revoked"` 及 `SessionRevokedEvent`（仅含 `tenant_id`/`user_id`/`session_id`/`token_digest`/`reason`/`revoked_at`，严禁携带 Token 明文）。
  - [ ] `pkg/sse/sse.go` 扩展：`Client` 增加 `SessionKey` 与 `ConnectedAt`；`Hub` 增加 `bySession` 索引与 `WithMaxConnsPerUser(8)`（超限淘汰最老连接并发送 `resync` 关闭帧）；新增 `DisconnectSession` / `DisconnectUser`（先投递 `event: session.revoked` 再关闭 `Done`）；心跳调整为 `25s`；`StreamHandler` 调用 `http.NewResponseController(w).SetWriteDeadline(time.Time{})` 解除整条长连写期限，仅保留单次写 `10s` 超时。
  - [ ] `api/proto/desk/v1/desk.proto`（或新增路由绑定）与网关处理器新增 `GET /blade-realtime/stream`（`AUTHENTICATED`, `custom_handler: true`, `timeout_ms: 0`），原 `GET /blade-desk/notice/stream` 保留为同一处理器兼容别名；单流寿命调整为 `min(claims.ExpiresAt, now + 30*time.Minute)`。
  - [ ] `servicecontext.go` 订阅 `TopicSessionRevoked`（`WithBroadcast`）调用 `DisconnectSession`/`DisconnectUser`；并在 `TopicRBACChanged` 中新增 `WithBroadcast` 轻量踢线订阅者，遇到 `delete_users`、`reset_password` 或禁用用户时立即调用 `DisconnectUser`。
  - [ ] 登出处理器（`auth_handler.go` / `session_handler.go`）在成功吊销令牌/会话后向 `MQBroker` 发布 `TopicSessionRevoked`（`MQBroker` 关闭时安全跳过）。
- **风险与注意事项**：核验 go-zero `TimeoutHandler` 与 `ResponseController.SetWriteDeadline` 在真实 HTTP 连接下不会在 `15s`/`5m` 截断流；踢线事件必须校验 `ev.TenantID == msg.TenantID` 防止跨租户误踢。
- **验收标准**：`.\scripts\check.ps1 -Target pkg -Race`、`.\scripts\check.ps1 -Target gateway -Race` 全绿；单测覆盖连接上限淘汰、25s 心跳可配、登出与禁用立即收到 `session.revoked` 并关闭连接、新旧双路径互通。

---

### `MSG-BE-02` 商城支付与直购状态变更 SSE 单播

- **优先级 / 波次 / 依赖**：P0 / Wave 1 / 依赖 `MSG-BE-01` / 状态：`[ ]`
- **问题根因与代码定位**：
  1. `services/commerce/internal/payment/recharge/worker.go`、`confirmation.go`、`direct_cancel.go`、`direct_fulfill.go`：充值入账（`CREDITED`）、直购转待履约（`PAID_PENDING_FULFILL`）、成交（`COMPLETED`）、兜底转余额（`FALLBACK_CREDITED`）与关单（`CLOSED`）状态落库后未发布实时事件，导致前端被迫在 3 处收银台持续轮询。
  2. `services/commerce/internal/svc/servicecontext.go:79-83,237`：`service-commerce` 已装配 `OutboxRunner`（独立锁键 `CommerceOutboxRelayLockKey`），可直接复用。
- **改造清单**：
  - [ ] `api/events/events.go` 新增 `TopicPaymentUpdated = "blade.commerce.payment.updated"` 与 `PaymentUpdatedEvent`（脱敏字段：`tenant_id`, `buyer_id`, `biz_type`, `biz_id`, `state`, `credit_state`, `order_id`, `updated_at`）。
  - [ ] 在 `services/commerce/internal/payment/recharge/` 新增轻量辅助函数 `publishPaymentUpdatedInTx(ctx, tx, ev)`：仅在 `MQBroker` 启用且存在 `blade_mq_outbox` 表时调用 `mq.PublishInTx`，事务提交后异步/非阻塞 `FlushOnce`；失败绝不回滚或阻塞资金主事务（若仅内存测试无 Outbox 表则按既有模式直发或跳过）。
  - [ ] 在以下终态/关键跃迁点同事务写入事件：充值 `CREDITED` / `CANCELLED` / `EXPIRED`、直购 `PAID_PENDING_FULFILL` / `COMPLETED` / `FALLBACK_CREDITED` / `CLOSED`。
  - [ ] `services/gateway/internal/svc/servicecontext.go` 以 `WithBroadcast` 订阅 `TopicPaymentUpdated`，严格校验租户一致性后调用 `SSEHub.SendToUser(ev.TenantID, ev.BuyerID.Int64(), sse.Event{Event: "payment.updated", Data: ev})`，绝不广播给其他买家或租户。
- **风险与注意事项**：事件载荷严禁包含商户号、第三方流水号、支付二维码原文或卡密内容；`SendToUser` 失败或客户端不在线时不影响资金与履约一致性。
- **验收标准**：`.\scripts\check.ps1 -Target api`、`commerce`、`gateway` 全绿；集成测试验证充值入账与直购成交后，买家在线连接收到 `payment.updated` 且同租户其他用户与跨租户用户均收不到。

---

### `MSG-BE-03` 收件箱 `sync_seq` 差量同步与公告读扩散已读机制

- **优先级 / 波次 / 依赖**：P0 / Wave 1 / 依赖 `MSG-BE-01` / 状态：`[ ]`
- **问题根因与代码定位**：
  1. `services/desk/internal/model/inbox.go` 与 `services/desk/internal/server/inbox.go`：`blade_desk_inbox` 无单调递增变更游标，客户端断线重连只能全量拉取 `summary`/`list`。
  2. `services/desk/internal/model/notice.go` 与 `services/desk/internal/server/deskserver.go`：`blade_notice` 无用户已读记录表和水位线，且 `DeleteNotices` 未发布 `notice.deleted` 实时事件。
- **改造清单**：
  - [ ] 新增迁移 `000043_messaging_sync_and_notice_read.up.sql` 与 `.down.sql`：创建序列 `blade_desk_inbox_sync_seq`；扩展 `blade_desk_inbox.sync_seq` 及部分索引 `ix_desk_inbox_sync`；回填存量 `sync_seq`；新建 `blade_notif_user_state` 与 `blade_notice_read`（严格遵守 0 外键/CHECK/触发器/生成列红线）。
  - [ ] 在 `services/desk/internal/server/inbox.go` 新增 `nextInboxSyncSeq(tx)`（PG 使用 `nextval('blade_desk_inbox_sync_seq')`，SQLite 单测使用原子递增模拟）；在 `SendTargetedNotification`、`MarkInboxRead`、`ResolveInboxByBiz` 中统一刷新 `sync_seq`；`TopicInboxPushed` 事件载荷补充 `sync_seq`。
  - [ ] 扩展 `api/proto/desk/v1/desk.proto` 并执行代码生成：新增 `SyncMyInbox`（`GET /blade-desk/inbox/sync`）、`MarkNoticeRead`（`POST /blade-desk/notice/read`）、`MarkAllNoticesRead`（`POST /blade-desk/notice/read-all`）、`GetNoticeUnreadSummary`（`GET /blade-desk/notice/unread-summary`）；`NoticeInfo` 增加 `is_read` 字段（按水位线与 `blade_notice_read` 读扩散合并计算）。
  - [ ] `DeskServer.DeleteNotices` 在同一事务内写入 `TopicNoticeDeleted`（`blade.desk.notice.deleted`）Outbox 事件；网关以 `WithBroadcast` 订阅后按租户广播 `notice.deleted`。
- **风险与注意事项**：`SyncMyInbox` 需防止大游标跨度全表扫描，单次限制 `limit <= 100`，若 `after_seq == 0` 或命中清理水位线边界则返回 `full_resync_required = true`；SQLite 测试分支须保持游标单调递增语义。
- **验收标准**：`.\scripts\check.ps1 -Target api`、`desk`、`gateway` 全绿；真实 PostgreSQL 执行 `000043` up/down/redlines 通过；单测覆盖新增/标已读/协同归档均推进 `sync_seq`、公告单条已读与 O(1) 水位线全标已读、`notice.deleted` 广播。

---

### `MSG-BE-04` 消息中台 Proto 契约、错误码 `48701`–`48714` 与核心迁移 `000044`

- **优先级 / 波次 / 依赖**：P0 / Wave 2 / 依赖 `MSG-BE-03` / 状态：`[ ]`
- **问题根因与代码定位**：当前缺少统一通知中台的领域契约、独占错误码及核心存储表（事件幂等记录、多渠道模板覆写、全渠道投递审计）。
- **改造清单**：
  - [ ] 新建 `pkg/xerr/notification.go` 定义错误码 `48701`–`48714`，在 `pkg/xerr/errors.go` 与 `pkg/xerr/messages_en.go` 补充 gRPC 映射与中英文文案。
  - [ ] 新建 `api/proto/notification/v1/notification.proto`（`logical_service: "desk"`, `gateway_exposed: true`），声明：`DispatchEvent`（`MACHINE`）、`GetQuietHours`/`SaveQuietHours`、`ListTemplates`/`SaveTemplate`/`PreviewTemplate`/`ResetTemplate`、`ListWebhookChannels`/`SaveWebhookChannel`/`DeleteWebhookChannel`/`TestWebhookChannel`、`ListDeliveryLogs`/`GetDeliveryLog`/`ReplayDeliveries`，并在 `api/proto/registry.go` 登记。
  - [ ] 新增迁移 `000044_notification_center_core.up.sql` 与 `.down.sql`：扩展 `blade_desk_inbox`（`event_code`, `priority`, `group_key`, `metadata_json`）与 `blade_desk_notification_preference`（`email_digest_mode`）；新建 `blade_notif_event_record`、`blade_notif_template`、`blade_notif_delivery` 及对应部分唯一与清理索引。
  - [ ] 执行 `gen_proto.ps1`、`sync-rpc-policies.go -write`、`gen-gateway.go -write`、`gen-openapi.go -write`，更新 `deploy/rpc/policies.json` 与 `api/openapi/openapi.yaml`。
- **风险与注意事项**：严格核对 `write_only`（Webhook Secret/URL）与 `server_injected` 标记，防止契约门禁失败；在 Phase 2 尚未实现的 Phase 3 RPC（如 Webhook/Replay）需返回 `codes.Unimplemented` 或明确桩状态，严禁静默成功。
- **验收标准**：`.\scripts\check-proto.ps1`、`.\scripts\check.ps1 -Target api`、`pkg`、`gateway`、`desk` 全绿；真实 PostgreSQL 执行 `000044` up/down/redlines 通过。

---

### `MSG-BE-05` 统一通知接入引擎与分车道 River 队列

- **优先级 / 波次 / 依赖**：P0 / Wave 2 / 依赖 `MSG-BE-04` / 状态：`[ ]`
- **问题根因与代码定位**：
  1. `services/desk/internal/logic/outbox_cleanup.go:180-220`：当前 `river_desk` 仅配置了 `river.QueueDefault` 单队列，缺少按优先级/慢 IO 隔离的多队列车道。
  2. `services/system/internal/server/notification_recipients.go`：当前仅返回 `[]int64` 用户 ID，无法为统一通知中台提供邮箱与用户语言偏好。
- **改造清单**：
  - [ ] 扩展 `api/proto/system/v1/system.proto` 与 `services/system/internal/server/notification_recipients.go`：新增内部 `MACHINE` RPC `ResolveNotificationTargets`（`callers: ["desk"]`, scope `blade.rpc.system.notif-targets`），支持按 `user_ids` / `role_ids` / `permission` / `dept_ids` 查询活跃用户（`status = 1 AND is_deleted = 0`），返回 `{user_id, email, preferred_locale}`（强制单次上限如 `1000` 并去重）。
  - [ ] 新建独立领域包 `services/desk/internal/notification/`：
    - `catalog.go`：统一内置事件目录（`event_code`、`priority`、`mandatory`、默认通道、变量白名单及旧 `event_type` 映射）；
    - `template.go`：内置双语默认模板 + `blade_notif_template` 租户覆写读取、变量白名单校验、XSS/头注入清洗、沙箱预览（复用 `pkg/mail` 清洗思路）；
    - `ingest.go`：实现 `DispatchEvent`（校验参数与摘要、事务内幂等写入 `blade_notif_event_record` + `job.InsertInGormTx` 入队）。
  - [ ] 扩展 `services/desk/internal/logic/` 中的 `river_desk` 队列配置，划分 4 车道：`notif_realtime`（并发 8）、`notif_email`（并发 4）、`notif_webhook`（并发 4）、`default`（并发 2）；非 PostgreSQL 单测路径提供轻量回退执行器。
- **风险与注意事项**：`ResolveNotificationTargets` 仅允许 `MACHINE` 身份且严格校验租户一致性，严禁跨租户泄露邮箱；同 `idempotency_key` 不同载荷摘要必须返回 `48702` (`NotifIdempotencyConflict`)。
- **验收标准**：`.\scripts\check.ps1 -Target api`、`system`、`desk -Race` 全绿；单测覆盖幂等重入、摘要冲突拒绝、模板白名单拦截/清洗/预览、4 队列并发隔离与受众去重。

---

### `MSG-BE-06` 站内 + 邮件双通道打通与个人规则引擎

- **优先级 / 波次 / 依赖**：P0 / Wave 2 / 依赖 `MSG-BE-05` / 状态：`[ ]`
- **问题根因与代码定位**：
  1. `api/proto/mail/v1/mail.proto`：`SendMail` 的 `rpc.callers` 仅包含 `["auth"]`，未对 `desk` 放行。
  2. `pkg/mail/defaults.go`：仅内置 5 个场景（4 个认证验证码 + 1 个诊断测试邮件），缺少通用通知与摘要场景。
  3. `services/desk/internal/model/inbox.go`：`email_enabled` 长期为预留字段，无免打扰时段与强触达白名单规则引擎。
- **改造清单**：
  - [ ] `pkg/mail/defaults.go` 新增内置场景 `notification.alert` 与 `notification.digest`（`ephemeral: false`，双语默认模板与变量白名单）。
  - [ ] `api/proto/mail/v1/mail.proto` 将 `SendMail` 的 `rpc.callers` 扩展为 `["auth", "desk"]`，同步运行 `sync-rpc-policies.go -write` 与 `gen-openapi.go -write`（`service-auth` 验证码调用保持 P0 同步不变）。
  - [ ] 在 `services/desk/internal/notification/rules.go` 实现规则引擎：强触达白名单保护（`mandatory` 不可退订站内信）、个人偏好（`inbox_enabled`, `email_enabled`, `email_digest_mode`）、个人免打扰时段判断（支持跨午夜窗口与 IANA 时区校验，非法返回 `48714`）。
  - [ ] 实现 `notif_realtime` Worker（写 `blade_desk_inbox` + 推进 `sync_seq` + 同事务写 `TopicInboxPushed` Outbox）与 `notif_email` Worker（事务外通过 `Upstreams.System` 复用连接以 `MACHINE` 身份调 `MailService.SendMail`，禁用自动重试由 River 控退避，成功后更新 `channel_mask |= 2`）。
  - [ ] 实现 `GetQuietHours` / `SaveQuietHours` 以及每次投递（含被规则抑制）写入 `blade_notif_delivery` 脱敏流水。
- **风险与注意事项**：`service-desk` 出站调用 `MailService.SendMail` 时必须使用干净机器上下文（剥离用户 Claims/Metadata）且放在 DB 事务之外；邮箱缺失或租户未配邮件通道时记 `SUPPRESSED / CHANNEL_UNAVAILABLE` 而非盲目无限重试。
- **验收标准**：`.\scripts\check.ps1 -Target api`、`pkg`、`system`、`desk -Race` 全绿；端到端验证同时开启站内与邮件的用户收到双通道投递，关闭邮件或命中免打扰时正确记录 `SUPPRESSED` 且强触达站内通知不可被关闭。

---

### `MSG-BE-07` 业务侧迁入统一事件分发与历史补偿收口

- **优先级 / 波次 / 依赖**：P1 / Wave 2 / 依赖 `MSG-BE-06` / 状态：`[ ]`
- **问题根因与代码定位**：
  1. `services/commerce/internal/payment/recharge/notifier.go`：自行查权限接收人、拼接中文标题摘要、写前端路由，且维护独立 24h 补偿扫描（`CompensatePendingRefundNotifications`）。
  2. `services/desk/internal/logic/table_cleanup.go`：缺少 `blade_notif_delivery`、`blade_notif_event_record` 的有界清理任务。
- **改造清单**：
  - [ ] 新增 `commerce` → `desk` 通知适配器实现（基于 `NotificationServiceClient.DispatchEvent`，传递确定性 `idempotency_key` 如 `refund_pending:<refund_id>` 与结构化 `vars`，通过灰度配置开关切换新旧路径）。
  - [ ] 保持 `desk` 历史 `SendTargetedNotification` / `ResolveInboxByBiz` 兼容运行（内部委派/保留直至切换验证完毕）；协同待办归档 `ResolveInboxByBiz` 保持低延迟。
  - [ ] 在 `commerce` 切换至 `DispatchEvent` 且完成联调验证后，默认收敛/关闭冗余 `RefundNotifyCompensateWorker`（或仅保留针对 RPC 短暂不可达的 Outbox 级兜底）。
  - [ ] 在 `services/desk/internal/logic/` 新增 `NotifRetentionCleaner`（挂载 `river_desk` `default` 队列）：按有界小批次清理过期 `blade_notif_delivery`（`SENT`/`SUPPRESSED` 默认 30 天，`FAILED`/`DEAD_LETTER` 保留 90 天）及终态 `blade_notif_event_record`。
- **风险与注意事项**：灰度切换期间必须保证同一退款单不会因新旧两条路径并发触发产生重复站内信（依赖 `blade_desk_inbox` 唯一键兜底）；不得误删未处理 `DEAD_LETTER` 记录。
- **验收标准**：`.\scripts\check.ps1 -Target commerce`、`desk` 全绿；验证新适配器与旧接口切换均无重复收件箱条目且 `NotifRetentionCleaner` 严格保留超期未满与死信记录。

---

### `MSG-BE-08` 租户级 Webhook / IM 机器人通道

- **优先级 / 波次 / 依赖**：P1 / Wave 3 / 依赖 `MSG-BE-06` / 状态：`[ ]`
- **问题根因与代码定位**：当前系统缺少将运营待办、异常告警或公告外推至飞书、钉钉、企业微信或通用 HTTP Webhook 的能力。
- **改造清单**：
  - [ ] 新增迁移 `000045_notification_webhook_and_menus.up.sql` 与 `.down.sql`：新建 `blade_notif_webhook_channel` 表及菜单权限种子（ID 号段 **`1123598815738681540` – `1123598815738681559`**，仅默认授权管理员角色）。
  - [ ] 在 `services/desk/internal/notification/webhook/` 实现四类驱动适配器：`FEISHU`（互动卡片/文本 + 签名）、`DINGTALK`（Markdown + HMAC-SHA256 签名）、`WECOM`（Markdown）、`GENERIC_WEBHOOK`（标准 JSON + `X-Blade-Signature-256` + `X-Blade-Timestamp`）。
  - [ ] 接入 AES-256-GCM 密钥环加解密（`endpoint_url_enc`, `signing_secret_enc`, `custom_headers_enc`；参考 `services/system/internal/mail/keyring.go`）；查询响应仅返回脱敏域名与掩码，编辑留空/`"******"` 保留原密文；用后擦除明文字节。
  - [ ] 强制通过 `pkg/httputil` 防 SSRF 安全拨号器（拦截回环、内网与云元数据地址）；实现 `ListWebhookChannels` / `SaveWebhookChannel` / `DeleteWebhookChannel` / `TestWebhookChannel` 与 `notif_webhook` 队列异步投递 Worker（写入 `blade_notif_delivery`）。
- **风险与注意事项**：防 SSRF 校验必须在创建与每次真实拨号时均生效（防 DNS 重绑定）；禁用 HTTP 重定向跟随或对重定向目标重新校验 SSRF。
- **验收标准**：`.\scripts\check.ps1 -Target desk -Race`、`gateway` 全绿；真实 PostgreSQL 执行 `000045` up/down/redlines 通过；单测覆盖 4 驱动报文/签名、SSRF 拦截、密钥只写不回显与测试诊断。

---

### `MSG-BE-09` 频控（Redis 滑动窗口）与 Digest 摘要聚合

- **优先级 / 波次 / 依赖**：P2 / Wave 3 / 依赖 `MSG-BE-06` / 状态：`[ ]`
- **问题根因与代码定位**：高频业务事件（如短时间批量退款申请）直接按条发送邮件或 Webhook 易造成轰炸并触发上游邮局/IM 限流。
- **改造清单**：
  - [ ] 新增迁移 `000046_notification_digest_bucket.up.sql` 与 `.down.sql`：新建 `blade_notif_digest_bucket` 及部分唯一/扫描索引。
  - [ ] 在 `services/desk/internal/notification/ratelimit.go` 基于现有 Redis 实现滑动窗口频控（`EVALSHA` 脚本），超限记录 `SUPPRESSED / RATE_LIMITED`；Redis 不可用时采用进程内有界兜底或按策略安全放行并告警。
  - [ ] 实现 Digest 聚合逻辑：规则引擎命中 `DIGEST_5M` / `DIGEST_1H` 的邮件/Webhook 事件原子合入对应 `COLLECTING` 桶（`items_json` 最多保留 50 条摘要，超出累加 `overflow_count`）。
  - [ ] 在 `river_desk` `default` 队列注册周期 `DigestFlushWorker`：PostgreSQL 下使用短事务 `FOR UPDATE SKIP LOCKED` 认领到期桶置 `FLUSHING`，在事务外渲染 `notification.digest` 模板并发信/推 Webhook，回填终态 `SENT`/`FAILED`。
- **风险与注意事项**：并发合并同一 `bucket_key` 须依赖 `uq_notif_digest_collecting` 部分唯一索引做重试收敛，防止丢条目或并发产生双份摘要；强触达 `mandatory` 事件不得进入长时间 Digest 延迟。
- **验收标准**：`.\scripts\check.ps1 -Target desk -Race` 全绿；真实 PostgreSQL 执行 `000046` up/down/redlines 通过；单测验证 5 分钟内 20 条退款事件仅发送 1 封摘要邮件且频控超限正确记录抑制原因。

---

### `MSG-BE-10` 投递审计查询、死信幂等重放与可观测/E2E 收口

- **优先级 / 波次 / 依赖**：P1 / Wave 3 / 依赖 `MSG-BE-06`, `MSG-BE-08` / 状态：`[ ]`
- **问题根因与代码定位**：缺少统一的投递排障查询、死信手动重放以及低基数 Prometheus 指标，无法量化 SSE 连接数、断连原因与各渠道投递成功率。
- **改造清单**：
  - [ ] 实现 `ListDeliveryLogs`（支持按渠道、状态、事件编码、时间范围筛选分页，严格多租户隔离与脱敏）、`GetDeliveryLog` 及 `ReplayDeliveries`（仅允许 `FAILED`/`DEAD_LETTER` 状态重放，其他返回 `48713`，逐项返回结果列表以配合前端 `BatchResultDialog`）。
  - [ ] `pkg/metrics` 增补并暴露 6 项低基数指标：`blade_sse_connections_active`、`blade_sse_events_total`、`blade_sse_disconnects_total`、`blade_notif_events_total`、`blade_notif_deliveries_total`、`blade_notif_delivery_duration_seconds`。
  - [ ] 补齐多网关副本（真实 Redis Streams）端到端验收测试：覆盖 `session.revoked` 跨副本踢线、`payment.updated` 精准单播隔离、`sync_seq` 差量重连、公告水位线全标已读、站内+邮件+Webhook 多通道编排及死信重放。
  - [ ] 全库验证迁移 `000043`–`000046` 空库初始化与存量升级一致性，通过 `VerifyPostgreSQLArchitectureRedlines`。
- **风险与注意事项**：Prometheus 标签严禁包含 `tenant_id`、`user_id`、`target_id` 或 `biz_id` 等高基数值；批量重放必须加单批条数上限（如 `50`）与独立幂等保护，避免误操作放大投递。
- **验收标准**：`.\scripts\check.ps1` 全仓门禁通过；真实 PostgreSQL + Redis 集成测试全绿；`git status` 仅包含预期变更。
