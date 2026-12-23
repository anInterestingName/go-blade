# 统一消息与实时推送系统重构技术设计方案

- **版本**: 1.0（Draft / Proposed）
- **日期**: 2026-12-23
- **关联 ADR**: [ADR 0006: 统一消息触达中台与实时推送双平面架构](adr/0006-unified-messaging-and-realtime-push.md)
- **后端工单**: [messaging-work-orders.md](messaging-work-orders.md)（`MSG-BE-01` ~ `MSG-BE-10`）
- **前端工单**: `Saber/doc/guide/messaging-work-orders.md`（`MSG-FE-01` ~ `MSG-FE-07`）
- **预留跨仓需求编号**: `REQ-2026-061`（待评审定案后登记至 `Saber/doc/requirements-index.md`）

---

## 1. 设计目标与工程基线

### 1.1 核心目标

1. **实时传输降耗**：通过同源多标签页单连接选主（`navigator.locks` + `BroadcastChannel`）、取消 5 分钟硬断、优化心跳与退避重置机制、跳过 `NProgress`，彻底消除前端“重复建连、频繁断流重连、无谓请求放大”。
2. **消除业务轮询**：将充值与直购支付状态变更接入统一 SSE 单播推送，使收银台 3 处 `setInterval` 轮询降级为仅离线兜底。
3. **统一通知中台**：将分散的公告、个人收件箱、邮件通知与未来 Webhook/IM 机器人收口为六段式统一触达流水线（幂等接入 → 受众解析 → 规则引擎 → 模板渲染 → 分车道异步投递 → 投递审计与死信重放）。
4. **差量同步与混合扩散**：为写扩散的个人收件箱补齐单调游标 `sync_seq` 差量补齐；为读扩散的全租户公告补齐已读表与水位线。
5. **平缓演进、零破坏切换**：兼容既有 `/blade-desk/notice/stream`、`SendTargetedNotification`、`ResolveInboxByBiz` 等接口与前端路径，支持按 Phase 1 → Phase 3 分期交付与灰度回退。

### 1.2 非目标

- 本期不引入 WebSocket 双向长连接协议（仅保留未来高频 IM/协同编辑场景按需扩展）。
- 本期不立即物理拆分独立 `service-notification` 微服务进程。
- 本期不搬迁 `service-system` 的邮件通道配置、加密凭据与投递日志表；`service-auth` 验证码继续保持 P0 同步直发。
- 本期不接入短信（SMS）与移动端 App Push/Web Push，但通过统一渠道驱动接口预留扩展点。

### 1.3 仓库基线事实（2026-12-23）

| 项目 | 当前基线 | 本次规划独占号段 / 变更 |
| --- | --- | --- |
| 最新 PG 迁移 | `000042_vpn_inbound_review.up.sql` | 新增 **`000043` – `000046`**（含 `.up.sql` 与 `.down.sql`） |
| 错误码号段 | `480xx` Prompt、`481xx` Tag、`482xx` Commerce、`483xx` Settings、`484xx` Mail、`485xx` Resource、`486xx` VPN | 新建 `pkg/xerr/notification.go`，独占 **`48701` – `48714`** |
| 菜单主键 ID | `1123598815738681530`（迁移 `000039`） | 新增菜单与按钮种子独占 **`1123598815738681540` – `1123598815738681559`** |
| 既有 Outbox / River | `service-commerce`（`blade:mq:outbox:relay:commerce:lock`、`river_commerce`）、`service-desk`（`blade:mq:outbox:relay:desk:lock`、`river_desk`） | 直接复用 `river_desk` 并扩展 4 队列；`commerce` 复用既有 `OutboxRunner` |
| 跨仓需求索引 | `Saber/doc/requirements-index.md` 最新为 `REQ-2026-060` | 预留 `REQ-2026-061`（待评审确认后登记） |

---

## 2. 总体架构设计（双平面分离）

```mermaid
flowchart TB
    subgraph Biz["业务微服务"]
        Auth["service-auth (验证码 P0 同步快道)"]
        Commerce["service-commerce (支付/退款/直购)"]
        System["service-system (RBAC/受众解析/MailService)"]
        Other["其他域 (vpn / resource / ai / ...)"]
    end

    subgraph Center["统一通知中台 (services/desk/internal/notification)"]
        Ingest["1. 接入与幂等 (blade_notif_event_record)"]
        Audience["2. 受众解析 (用户/角色/权限/部门/全租户)"]
        Rules["3. 规则引擎 (mandatory/偏好/免打扰/频控/Digest)"]
        Template["4. 模板与 i18n 渲染 (blade_notif_template)"]
        Lanes["5. 分车道 River 队列 (river_desk)"]
        Audit["6. 投递审计与死信重放 (blade_notif_delivery)"]
        Ingest --> Audience --> Rules --> Template --> Lanes --> Audit
    end

    subgraph Storage["存储与渠道"]
        InboxDB["blade_desk_inbox (写扩散 + sync_seq)"]
        NoticeDB["blade_notice + blade_notice_read + 水位线 (读扩散)"]
        MailSvc["system MailService (SMTP / Resend)"]
        Webhook["Webhook / IM 机器人 (飞书/钉钉/企微/通用)"]
    end

    MQ["Outbox + Redis Streams (Broadcast / Queue)"]

    subgraph RT["实时传输平面 (service-gateway)"]
        Hub["pkg/sse.Hub (tenant / user / session 二级索引)"]
        SSE["GET /blade-realtime/stream (兼容 /blade-desk/notice/stream)"]
        Hub --> SSE
    end

    subgraph FE["Saber 前端"]
        Leader["Leader Tab (navigator.locks + SSE)"]
        BC["BroadcastChannel 帧分发"]
        Tabs["其他标签页 / 收银台 / 顶栏通知中心 / 公告页"]
        Leader --> BC --> Tabs
    end

    Auth -->|"MACHINE 同步直发"| MailSvc
    Commerce -->|"DispatchEvent (用户触达)"| Ingest
    Other -->|"DispatchEvent"| Ingest
    Commerce -->|"PublishInTx (瞬时状态)"| MQ
    Center -->|"ResolveNotificationTargets"| System
    Lanes -->|"notif_realtime"| InboxDB
    Lanes -->|"notif_email"| MailSvc
    Lanes -->|"notif_webhook"| Webhook
    InboxDB -->|"Outbox"| MQ
    NoticeDB -->|"Outbox"| MQ
    System -->|"RBACChanged / Auth SessionRevoked"| MQ
    MQ -->|"Broadcast"| Hub
    SSE --> Leader
```

### 2.1 双平面职责边界

| 平面 | 所属组件 | 承载内容 | 持久性要求 |
| --- | --- | --- | --- |
| **实时传输平面** | `service-gateway`、`pkg/sse`、`pkg/mq` | `connected`、`notice.published`、`notice.deleted`、`inbox.message`、`inbox.resolved`、`payment.updated`、`session.revoked`、`resync` | **弱持久（尽力推送）**：丢帧可通过 `sync_seq` 差量接口或状态查询恢复 |
| **统一通知触达中台** | `services/desk/internal/notification/`、`notification.v1.NotificationService` | 站内信 Inbox、公告 Notice 已读、邮件 Email、Webhook/IM、规则/频控/Digest/模板/重放 | **强持久（At-Least-Once + 幂等）**：业务事件原子落库，失败指数退避重试，终态进死信可重放 |

---

## 3. 事件模型与跨服务 MQ 契约

### 3.1 MQ 主题清单（`api/events/events.go`）

| 主题常量 | 主题名称 | 发布方 | 消费方与模式 | 用途 |
| --- | --- | --- | --- | --- |
| `TopicRBACChanged` | `blade.system.rbac.changed` | `service-system` | 网关（既有 Queue 失效缓存；**新增 Broadcast** 联动踢线禁用/删用户/改密） | 缓存失效 + SSE 强制踢线 |
| `TopicSessionRevoked` *(新增)* | `blade.auth.session.revoked` | `service-gateway` / `service-auth` | 网关（`WithBroadcast`） | 用户登出或会话吊销后立即断开对应 SSE 连接 |
| `TopicNoticePublished` | `blade.desk.notice.published` | `service-desk` | 网关（`WithBroadcast`） | 租户公告新增/修改实时广播 |
| `TopicNoticeDeleted` *(新增)* | `blade.desk.notice.deleted` | `service-desk` | 网关（`WithBroadcast`） | 租户公告删除实时广播（前端移除未读与列表项） |
| `TopicInboxPushed` | `blade.desk.inbox.pushed` | `service-desk` | 网关（`WithBroadcast`） | 个人定向收件箱单播推送（新增携带 `sync_seq`） |
| `TopicInboxResolved` | `blade.desk.inbox.resolved` | `service-desk` | 网关（`WithBroadcast`） | 协同待办归档消红点单播（新增携带各接收人 `sync_seq` 映射或触发增量拉取） |
| `TopicPaymentUpdated` *(新增)* | `blade.commerce.payment.updated` | `service-commerce` | 网关（`WithBroadcast`） | 充值/直购状态变更单播买家（消灭收银台轮询） |

### 3.2 新增事件载荷（脱敏、雪花 ID 序列化为字符串）

```go
// PaymentUpdatedEvent 支付或直购状态变更脱敏事件（绝不含商户号、渠道报文或用户隐私）。
type PaymentUpdatedEvent struct {
    TenantID    string `json:"tenant_id"`
    BuyerID     ID     `json:"buyer_id"`
    BizType     string `json:"biz_type"`     // "RECHARGE" | "DIRECT_PURCHASE"
    BizID       ID     `json:"biz_id"`       // recharge_id 或 direct_purchase_id
    State       string `json:"state"`        // 支付或直购主状态
    CreditState string `json:"credit_state"` // 充值入账状态（RECHARGE 场景可选）
    OrderID     ID     `json:"order_id"`     // 直购成交订单 ID（可选）
    UpdatedAt   string `json:"updated_at"`   // UTC RFC3339Nano
}

// SessionRevokedEvent 会话主动吊销踢线事件（不携带任何 Token 原文）。
type SessionRevokedEvent struct {
    TenantID      string `json:"tenant_id"`
    UserID        ID     `json:"user_id"`
    SessionID     string `json:"session_id,omitempty"` // 为空表示踢断该用户全部活跃连接
    TokenDigest   string `json:"token_digest,omitempty"` // 令牌 SHA-256 摘要前 16 字节十六进制，用于精准踢线
    Reason        string `json:"reason"`               // "logout" | "user_disabled" | "user_deleted" | "password_reset"
    RevokedAt     string `json:"revoked_at"`
}

// NoticeDeletedEvent 公告删除广播事件。
type NoticeDeletedEvent struct {
    TenantID  string `json:"tenant_id"`
    NoticeIDs []ID   `json:"notice_ids"`
    DeletedAt string `json:"deleted_at"`
}
```

### 3.3 统一通知事件目录（Event Catalog）

内置事件目录收敛于 `services/desk/internal/notification/catalog.go`，统一声明元数据：

| `event_code` | 默认优先级 | 强触达 (`mandatory`) | 默认通道 | 支持聚合 | 变量白名单 |
| --- | :---: | :---: | --- | :---: | --- |
| `commerce.refund.pending` | `P1` | `false` | `INBOX`（可选 `EMAIL`/`WEBHOOK`） | `EMAIL`/`WEBHOOK` 支持 `DIGEST` | `refund_id`, `amount_yuan`, `points_yuan`, `manual_confirm` |
| `commerce.refund.result` | `P1` | `true`（资金结果不可退订站内信） | `INBOX`, `EMAIL` | 否 | `refund_id`, `recharge_id`, `amount_yuan`, `points_yuan`, `result`, `review_note` |
| `commerce.direct_purchase.fallback` | `P1` | `true`（资金变动不可退订站内信） | `INBOX`, `EMAIL` | 否 | `direct_id`, `product_name`, `amount_yuan`, `reason_text` |
| `security.account.alert` *(预留)* | `P0` | `true` | `INBOX`, `EMAIL` | 否 | `action`, `ip_masked`, `occurred_at` |
| `desk.notice.published` | `P2` | `false` | `NOTICE`（可选 `WEBHOOK`） | 否 | `notice_id`, `title`, `category` |

> **兼容映射**：历史 `event_type`（`PAYMENT_REFUND_PENDING`、`PAYMENT_REFUND_RESULT`、`DIRECT_PURCHASE_FALLBACK`）与新 `event_code` 建立双向静态映射，保证既有接口与前端历史展示零断裂。

---

## 4. 存储模型与 PostgreSQL 增量迁移规划

所有新增 DDL 必须严格遵守工程数据库硬性红线：
- **0 外键**（`FOREIGN KEY` / `REFERENCES`）；
- **0 业务 `CHECK` 约束**（全部枚举与状态机由应用层领域服务守卫）；
- **0 触发器 / 存储过程 / 业务函数**；
- **0 `GENERATED ALWAYS AS (...) STORED` 生成列**；
- 条件唯一统一使用 PostgreSQL **部分唯一索引**（`CREATE UNIQUE INDEX ... WHERE ...`）；
- 物理列序严格遵循：**`id → 核心业务字段 → tenant_id → 基础元数据`**。

### 4.1 迁移 `000043_messaging_sync_and_notice_read`（Wave 1）

1. **`blade_desk_inbox_sync_seq` 序列**：用于单调分配收件箱变更游标（PostgreSQL 使用 `nextval('blade_desk_inbox_sync_seq')`；SQLite 单测环境通过进程内原子计数器等价模拟）。
2. **扩展 `blade_desk_inbox`**：
   - 新增 `sync_seq BIGINT NOT NULL DEFAULT 0`；
   - 新增部分索引 `ix_desk_inbox_sync ON blade_desk_inbox (tenant_id, recipient_user_id, sync_seq) WHERE is_deleted = 0`；
   - 任何写入（新增 / `MarkInboxRead` / `ResolveInboxByBiz`）均在同一 SQL/事务内刷新 `sync_seq` 为最新序列值，保证变更必然被后续 `after_seq` 增量同步捕获。
   - **存量回填**：`UPDATE blade_desk_inbox SET sync_seq = nextval('blade_desk_inbox_sync_seq') WHERE sync_seq = 0;`（迁移期低峰执行或分批执行）。
3. **新建 `blade_notif_user_state`**（用户通知水位线与免打扰设置）：

```sql
CREATE TABLE blade_notif_user_state (
    id bigint NOT NULL,
    user_id bigint NOT NULL,
    notice_read_watermark timestamp(3) without time zone NULL DEFAULT NULL,
    quiet_hours_enabled boolean NOT NULL DEFAULT false,
    quiet_start_min smallint NOT NULL DEFAULT 1320, -- 默认 22:00 (22*60)
    quiet_end_min smallint NOT NULL DEFAULT 480,    -- 默认 08:00 (8*60)
    timezone varchar(64) COLLATE "C" NOT NULL DEFAULT 'Asia/Shanghai',
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT pk_notif_user_state PRIMARY KEY (id)
);
CREATE UNIQUE INDEX uq_notif_user_state_tenant_user
    ON blade_notif_user_state (tenant_id, user_id) WHERE is_deleted = 0;
```

4. **新建 `blade_notice_read`**（公告读扩散已读明细表）：

```sql
CREATE TABLE blade_notice_read (
    id bigint NOT NULL,
    user_id bigint NOT NULL,
    notice_id bigint NOT NULL,
    read_time timestamp(3) without time zone NOT NULL,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT pk_notice_read PRIMARY KEY (id)
);
CREATE UNIQUE INDEX uq_notice_read_tenant_user_notice
    ON blade_notice_read (tenant_id, user_id, notice_id) WHERE is_deleted = 0;
CREATE INDEX ix_notice_read_notice
    ON blade_notice_read (tenant_id, notice_id) WHERE is_deleted = 0;
```

> **公告未读判定规则（读扩散）**：公告处于有效发布态（`status = 1 AND is_deleted = 0`），且同时满足：`create_time > COALESCE(user_state.notice_read_watermark, '-infinity')` **且** `blade_notice_read` 中无对应 `(tenant_id, user_id, notice_id)` 记录。点击“全部公告标为已读”仅需将 `notice_read_watermark` 更新为当前时间，时间复杂度 O(1)。

### 4.2 迁移 `000044_notification_center_core`（Wave 2）

1. **扩展 `blade_desk_inbox`**：
   - `event_code varchar(64) COLLATE "C" NOT NULL DEFAULT ''`
   - `priority varchar(8) COLLATE "C" NOT NULL DEFAULT 'P1'`
   - `group_key varchar(128) COLLATE "C" NOT NULL DEFAULT ''`
   - `metadata_json text NOT NULL DEFAULT '{}'`（仅存脱敏结构化摘要，严禁敏感凭据）
2. **扩展 `blade_desk_notification_preference`**：
   - `email_digest_mode varchar(16) COLLATE "C" NOT NULL DEFAULT 'IMMEDIATE'`（取值：`IMMEDIATE` | `DIGEST_5M` | `DIGEST_1H`）
3. **新建 `blade_notif_event_record`**（接入幂等记录表）：
   - 物理列序：`id`, `idempotency_key`, `event_code`, `source_service`, `biz_type`, `biz_id`, `priority`, `audience_json`, `vars_json`, `locale_hint`, `dispatch_state`（`ACCEPTED`/`DISPATCHED`/`PARTIAL_FAILED`/`FAILED`）, `resolved_recipient_count`, `error_summary`, `trace_id`, `tenant_id`, 基础元数据。
   - 索引：部分唯一索引 `uq_notif_event_idempotency (tenant_id, idempotency_key) WHERE is_deleted = 0`；列表索引 `ix_notif_event_list (tenant_id, create_time DESC, id DESC) WHERE is_deleted = 0`。
4. **新建 `blade_notif_template`**（统一多渠道模板覆写表）：
   - 物理列序：`id`, `event_code`, `channel`（`INBOX`/`EMAIL`/`WEBHOOK`）, `locale`（`zh-CN`/`en-US`）, `title_tpl`, `body_tpl`, `action_url_tpl`, `format`（`TEXT`/`MARKDOWN`/`HTML`）, `lock_version`, `tenant_id`, 基础元数据。
   - 索引：部分唯一索引 `uq_notif_template_key (tenant_id, event_code, channel, locale) WHERE is_deleted = 0`。
5. **新建 `blade_notif_delivery`**（全渠道脱敏投递审计与死信重放表）：
   - 物理列序：`id`, `event_record_id`, `event_code`, `channel`, `target_type`（`USER`/`WEBHOOK_CHANNEL`）, `target_id`, `target_masked`, `delivery_status`（`PENDING`/`SENT`/`SUPPRESSED`/`FAILED`/`DEAD_LETTER`）, `suppress_reason`（`PREFERENCE_OFF`/`QUIET_HOURS`/`RATE_LIMITED`/`MANDATORY_FALLBACK`/`CHANNEL_UNAVAILABLE`）, `retry_count`, `error_code`, `error_message`, `provider_receipt`, `latency_ms`, `trace_id`, `last_attempt_at`, `tenant_id`, 基础元数据。
   - 索引：列表索引 `ix_notif_delivery_list (tenant_id, delivery_status, channel, create_time DESC, id DESC) WHERE is_deleted = 0`；清理索引 `ix_notif_delivery_cleanup (create_time, id) WHERE is_deleted = 0 AND delivery_status IN ('SENT', 'SUPPRESSED')`。

### 4.3 迁移 `000045_notification_webhook_and_menus`（Wave 3）

1. **新建 `blade_notif_webhook_channel`**（租户级 Webhook / IM 机器人配置表）：
   - 物理列序：`id`, `name`, `driver`（`FEISHU`/`DINGTALK`/`WECOM`/`GENERIC_WEBHOOK`）, `endpoint_url_enc`（AES-256-GCM 密文，防止泄露带 token 的完整 URL）, `endpoint_host_masked`, `signing_secret_enc`, `event_codes_json`, `custom_headers_enc`, `last_tested_at`, `last_test_ok`, `last_test_summary`, `lock_version`, `tenant_id`, 基础元数据（`status=1` 启用、`status=2` 停用）。
   - 索引：部分唯一索引 `uq_notif_webhook_name (tenant_id, name) WHERE is_deleted = 0`。
2. **菜单与按钮权限种子（ID 号段 `1123598815738681540` – `1123598815738681559`）**：
   - `1123598815738681540`：菜单「消息模板中心」（`notif_template`，权限 `notif:template:view`）
   - `1123598815738681541`：按钮「编辑模板」（`notif:template:edit`）
   - `1123598815738681542`：菜单「Webhook 通道」（`notif_webhook`，权限 `notif:webhook:view`）
   - `1123598815738681543`：按钮「维护通道」（`notif:webhook:edit`）
   - `1123598815738681544`：按钮「测试通道」（`notif:webhook:test`）
   - `1123598815738681545`：菜单「投递审计」（`notif_delivery`，权限 `notif:delivery:view`）
   - `1123598815738681546`：按钮「死信重放」（`notif:delivery:replay`）
   - 仅幂等授予默认管理员角色，普通角色不自动扩权。

### 4.4 迁移 `000046_notification_digest_bucket`（Wave 3）

- **新建 `blade_notif_digest_bucket`**（邮件与 Webhook 摘要聚合桶）：
  - 物理列序：`id`, `bucket_key`, `channel`, `target_type`, `target_id`, `event_code`, `digest_mode`, `window_end_at`, `item_count`, `items_json`（脱敏摘要快照，有界上限 50 条并记 `overflow_count`）, `bucket_state`（`COLLECTING`/`FLUSHING`/`SENT`/`FAILED`）, `tenant_id`, 基础元数据。
  - 索引：部分唯一索引 `uq_notif_digest_collecting (tenant_id, bucket_key) WHERE is_deleted = 0 AND bucket_state = 'COLLECTING'`；扫描部分索引 `ix_notif_digest_due (window_end_at, id) WHERE is_deleted = 0 AND bucket_state = 'COLLECTING'`。

---

## 5. 接口与 Protobuf 契约规划

### 5.1 网关统一实时端点

- `GET /blade-realtime/stream`（`AUTHENTICATED`，`custom_handler: true`，`timeout_ms: 0`，绕过普通请求短超时并由 `ResponseController.SetWriteDeadline(time.Time{})` 解除整条连接写截止，单次写操作保留 10s 超时）。
- `GET /blade-desk/notice/stream` 保留为指向同一处理器 `handleRealtimeSSEStream` 的兼容别名。

### 5.2 既有 `desk.proto` 增量扩展（Wave 1）

- `SyncMyInbox(after_seq, limit)` → `GET /blade-desk/inbox/sync`（`AUTHENTICATED`）：返回 `{items[], next_seq, has_more, full_resync_required, unread_count, open_action_count}`。当 `after_seq` 早于清理窗口或为 `0` 时置 `full_resync_required = true`，引导前端平滑回退全量刷新。
- `MarkNoticeRead(notice_id)` → `POST /blade-desk/notice/read`（`AUTHENTICATED`）。
- `MarkAllNoticesRead()` → `POST /blade-desk/notice/read-all`（`AUTHENTICATED`）。
- `GetNoticeUnreadSummary()` → `GET /blade-desk/notice/unread-summary`（`AUTHENTICATED`）。
- `ListNotices` 响应字段增量返回 `is_read`（读扩散计算结果）。

### 5.3 新增 `api/proto/notification/v1/notification.proto`（Wave 2–3）

`logical_service: "desk"`，`default_rpc_scope: "blade.rpc.desk.access"`，`gateway_exposed: true`：

| RPC 方法 | 访问级别 / HTTP 路由 | 说明 |
| --- | --- | --- |
| `DispatchEvent` | `MACHINE`（`callers: ["commerce", "vpn", "system", "resource", "ai"]`, scope `blade.rpc.desk.notif-dispatch`） | 业务方统一接入事件入口（强幂等 `idempotency_key`） |
| `GetQuietHours` / `SaveQuietHours` | `AUTHENTICATED` `GET/POST /blade-notif/preferences/quiet-hours` | 个人免打扰时段与时区配置 |
| `ListTemplates` / `SaveTemplate` / `PreviewTemplate` / `ResetTemplate` | `PERMISSION`（`notif:template:view` / `edit`）`/blade-notif/template/*` | 多渠道多语言模板管理与沙箱预览 |
| `ListWebhookChannels` / `SaveWebhookChannel` / `DeleteWebhookChannel` / `TestWebhookChannel` | `PERMISSION`（`notif:webhook:view` / `edit` / `test`）`/blade-notif/webhook/*` | Webhook / IM 机器人通道管理（密钥只写不回显） |
| `ListDeliveryLogs` / `GetDeliveryLog` | `PERMISSION`（`notif:delivery:view`）`/blade-notif/delivery/*` | 全渠道脱敏投递审计查询 |
| `ReplayDeliveries` | `PERMISSION`（`notif:delivery:replay`）`POST /blade-notif/delivery/replay` | 死信/失败记录单条或批量幂等重放 |

### 5.4 跨服务内部契约最小变更

1. `api/proto/mail/v1/mail.proto`：`SendMail` 的 `rpc.callers` 从 `["auth"]` 扩展为 `["auth", "desk"]`；`pkg/mail/defaults.go` 新增 `notification.alert` 与 `notification.digest` 两个内置场景模板。
2. `api/proto/system/v1/system.proto`：新增 `MACHINE` RPC `ResolveNotificationTargets`（`callers: ["desk"]`, scope `blade.rpc.system.notif-targets`），支持按 `user_ids` / `role_ids` / `permission` / `dept_ids` 解析有效激活用户（`status = 1 AND is_deleted = 0`）并返回 `{user_id, email, preferred_locale}`（上限受控防全表爆内存）。

### 5.5 错误码独占号段（`pkg/xerr/notification.go`：`48701` – `48714`）

| 错误码 | 常量名 | 含义 |
| --- | --- | --- |
| `48701` | `NotifEventUnsupported` | 未注册的事件编码 |
| `48702` | `NotifIdempotencyConflict` | 同幂等键载荷摘要冲突 |
| `48703` | `NotifAudienceEmpty` | 受众参数非法或为空 |
| `48704` | `NotifTemplateNotFound` | 模板不存在 |
| `48705` | `NotifTemplateInvalid` | 模板格式、变量白名单或 HTML 清洗校验失败 |
| `48706` | `NotifTemplateConflict` | 模板并发版本冲突（`lock_version` 陈旧） |
| `48707` | `NotifWebhookNotFound` | Webhook 通道不存在 |
| `48708` | `NotifWebhookConflict` | Webhook 通道名称重复或并发冲突 |
| `48709` | `NotifWebhookSSRFBlocked` | Webhook URL 被 SSRF 安全策略拦截 |
| `48710` | `NotifWebhookKeyringUnavailable` | 凭据加密密钥环不可用 |
| `48711` | `NotifWebhookTestFailed` | Webhook 连通性测试失败 |
| `48712` | `NotifDeliveryNotFound` | 投递审计记录不存在 |
| `48713` | `NotifDeliveryReplayInvalid` | 仅 `FAILED` / `DEAD_LETTER` 记录允许重放 |
| `48714` | `NotifQuietHoursInvalid` | 免打扰时段或时区参数非法 |

---

## 6. 实时推送、主动踢线与前端单连接协议

### 6.1 服务端 `pkg/sse.Hub` 增强

- **三级内存索引**：保留 `byTenant`、`byUser`，新增 `bySession`（`(tenantID, userID, sessionKey)`）。
- **连接上限保护**：单 `(tenantID, userID)` 默认最多保留 **`8`** 条活跃连接，超出时主动淘汰最老连接并下发 `resync` 关闭帧。
- **生命周期与心跳**：
  - 单流寿命改为 `min(claims.ExpiresAt, now + 30*time.Minute)`，并调用 `http.NewResponseController(w).SetWriteDeadline(time.Time{})` 配合单次写入 10s 截止；
  - 心跳周期由 `15s` 调整为 **`25s`**（适配主流 60s 反代超时并降低 40% 空闲写包）。
- **主动踢线**：
  - `DisconnectSession(tenantID, userID, sessionKey, reason)` / `DisconnectUser(tenantID, userID, reason)`：先向目标连接投递 `event: session.revoked` 帧，再关闭 `client.Done` 释放连接资源。
  - 触发源：① 登出处理器（`handleAcceptLogoutChallenge` / `handleBrowserSessionLogoutRoute`）发布 `TopicSessionRevoked`；② 网关监听 `TopicRBACChanged`（`WithBroadcast`），遇 `delete_users`、`reset_password` 或用户禁用事件时立即调用 `DisconnectUser`。

### 6.2 前端跨标签页单连接选主协议（`Saber`）

1. **Leader 选举**：利用浏览器原生 `navigator.locks.request('saber-realtime-leader:<tenant>:<user>', ...)` 竞争唯一领导权；Leader 标签页建立并维持唯一一条 `GET /blade-realtime/stream` 连接。当浏览器不支持 `navigator.locks` 时平滑降级为单标签直连模式。
2. **帧分发**：通过 `BroadcastChannel('saber-realtime:<tenant>:<user>')` 将 `connected`、`notice.published`、`notice.deleted`、`inbox.message`、`inbox.resolved`、`payment.updated`、`session.revoked`、`resync` 及领导者状态快照（`status`、`lastSyncSeq`）广播给同源全部标签页。Leader 关闭时锁自动释放，任意存活标签页立即接管。
3. **连接体验与防无限重连修复**：
   - Axios 请求标记 `meta: { silentError: true, skipProgress: true }`，彻底消除建连/重连触发顶栏 `NProgress` 进度条。
   - 标签页切后台增加 **`60s` 宽限期**（若存在其他可见 Follower 标签则不中断 Leader 连接）。
   - 停滞检测 `idleTimer` 由 `45s` 放宽至 **`65s`**（匹配服务端 `25s` 心跳，留足 2.5 个心跳容错）。
   - **修复无限循环重连**：仅当连接稳定存活 **`≥ 120s` 且至少收到 2 帧**后才清零 `attempt` 退避计数器；超过 6 次退避进入 `paused`，等待手动重试、网络恢复或切回前台触发。
   - 收到 `session.revoked` 帧时**立即中止并不再重连**，直接交由 `notifySessionExpired()` 统一收敛。
4. **差量同步状态机**：
   - 收到 `inbox.message` / `inbox.resolved` 后更新本地列表与角标，并推进 `lastSyncSeq`；
   - 重连成功（`connected`）或收到 `resync` 时，若 `lastSyncSeq > 0`，调用 `GET /blade-desk/inbox/sync?after_seq=<lastSyncSeq>` 增量补齐；仅当 `full_resync_required === true` 或首次加载时执行全量刷新。

### 6.3 消除收银台轮询降级规则

- `recharge-dialog.vue`（原 5s 轮询）、`shop.vue`（原 3s 轮询）、`direct-purchase-list.vue`（原 3s 轮询）订阅 `useRealtimeStore().onEvent('payment.updated', ...)`：
  - 匹配当前展示的 `biz_type + biz_id` 时立即触发**单次权威详情刷新**（以服务端 DB 状态为准，绝不直接信任前端状态推断）；
  - 当实时通道处于 `online` 状态时**暂停 `setInterval` 轮询**（仅保留本地倒计时）；
  - 当实时通道处于 `off`/`retrying`/`paused`/`unavailable` 时自动回退为低频兜底轮询（如 `8s`），一旦恢复 `online` 立即停表。

---

## 7. 六段式通知流水线与分车道异步治理

### 7.1 流水线阶段

1. **接入与幂等**：`DispatchEvent` 校验 `event_code`、受众与变量白名单，在同一事务内写入 `blade_notif_event_record`（基于 `(tenant_id, idempotency_key)` 唯一约束）并按车道插入 River 作业（使用 `job.InsertInGormTx` 确保与事件落库原子一致）。重复 `idempotency_key` 且载荷摘要相同直接返回原 `event_record_id`（幂等），摘要不同返回 `48702`。
2. **受众解析**：支持 `user_ids` / `role_ids` / `permission`（精确匹配） / `dept_ids` / `tenant_all`（公告），通过 `system.ResolveNotificationTargets` 仅获取活跃用户，按 `user_id` 去重。
3. **规则引擎**：
   - **强触达白名单 (`mandatory`)**：不可通过用户偏好退订站内信（或标为只读），也不被免打扰时段抑制站内信落库（但邮件/Webhook 仍按规则处理）。
   - **偏好过滤**：读取 `blade_desk_notification_preference`（`inbox_enabled`、`email_enabled`、`email_digest_mode`）。
   - **免打扰（Quiet Hours）**：按用户时区换算当前分钟数，跨午夜窗口（如 `22:00–08:00`）正确判断；命中时抑制邮件实时投递（记 `SUPPRESSED / QUIET_HOURS`）或推入次日晨间 Digest 桶，站内红点保持静默更新。
   - **频控**：基于 Redis 滑动窗口按 `(tenant_id, channel, target_id, event_code)` 限流（例如同用户同事件邮件每小时上限），超限记 `SUPPRESSED / RATE_LIMITED`。
   - **Digest 聚合**：命中 `DIGEST_5M` / `DIGEST_1H` 的邮件或 Webhook 写入 `blade_notif_digest_bucket`，到期由 River Worker 合并为 1 封摘要/1 条卡片发出。
4. **统一模板与 i18n 渲染**：优先命中租户覆写 `blade_notif_template`，未配置时回退代码内置默认模板（`zh-CN` / `en-US`）；严格执行变量白名单占位符校验与 HTML/Markdown 安全清洗（复用 `pkg/mail` 清洗与防邮件头注入能力）。
5. **分车道优先级队列（复用 `river_desk`）**：

| River 队列名 | 承载任务 | 默认并发 | 重试上限 | 设计目的 |
| --- | --- | :---: | :---: | --- |
| `notif_realtime` | 站内 Inbox 落库、Outbox 实时广播 | `8` | `5` | 最高优，毫秒/秒级送达，隔离慢速外部 I/O |
| `notif_email` | 调用 `system.MailService.SendMail` | `4` | `3` | 隔离 SMTP/HTTP 抖动与频控退避 |
| `notif_webhook` | 外部飞书/钉钉/企微/通用 Webhook HTTP POST | `4` | `3` | 隔离第三方超时与限流 |
| `default` | Digest 摘要刷新、投递流水留存清理、既有清理任务 | `2` | `3` | 后台批处理隔离 |

6. **投递审计与死信重放**：每次尝试均写入或更新 `blade_notif_delivery`（严格脱敏，禁止落明文验证码、Webhook Secret 或原始完整 URL）；达到最大重试上限置为 `DEAD_LETTER`，管理员可在审计台一键单条/批量幂等重放（重放不重复写已有站内记录）。

---

## 8. 安全、隐私与可观测性

### 8.1 安全与防滥用边界

- **防 SSRF 与凭据加密**：Webhook 通道复用 `pkg/httputil` 安全拨号器（拦截回环、内网 RFC1918/ULA、链路本地与云元数据地址）；`endpoint_url_enc`、`signing_secret_enc`、`custom_headers_enc` 使用 AES-256-GCM 密钥环加密存储，查询响应只返回脱敏主机与掩码，用后擦除明文字节。
- **Webhook 签名验真**：支持飞书/钉钉 HMAC-SHA256 时间戳签名及通用 Webhook `X-Blade-Signature-256` + `X-Blade-Timestamp`。
- **多租户与单播隔离**：网关消费每条 MQ 消息时强校验 `ev.TenantID != "" && ev.TenantID == msg.TenantID`；`payment.updated`、`inbox.message`、`inbox.resolved` 严格走 `SendToUser`，绝不向全租户广播。
- **日志脱敏**：投递流水与运行日志严禁出现完整收件邮箱原文（脱敏为 `a***@example.com`）、验证码、Webhook Secret 或带 Token 的完整 URL。

### 8.2 可观测性指标（接入 `pkg/metrics`）

- `blade_sse_connections_active{service}`（Gauge）：当前在线 SSE 连接数。
- `blade_sse_events_total{service, event, result}`（Counter）：推送成功与慢消费者丢弃/淘汰计数。
- `blade_sse_disconnects_total{service, reason}`（Counter）：断开原因（`client_close`/`ttl_rotate`/`slow_consumer`/`session_revoked`/`conn_limit`）。
- `blade_notif_events_total{event_code, result}`（Counter）：接入成功、幂等命中、失败计数。
- `blade_notif_deliveries_total{channel, status}`（Counter）：各渠道 `sent`/`suppressed`/`failed`/`dead_letter` 计数。
- `blade_notif_delivery_duration_seconds{channel}`（Histogram）：各渠道投递耗时分布（控制低基数，严禁放入 `tenant_id`/`user_id`）。

---

## 9. 渐进演进、部署与回滚策略

| 阶段 | 包含工单 | 部署顺序 | 回滚方式 |
| --- | --- | --- | --- |
| **Phase 1 / Wave 1** | `MSG-BE-01`~`03`、`MSG-FE-01`~`03` | 迁移 `000043` → `system`/`desk`/`commerce`/`gateway` → `Saber` | 前端开关 `VITE_APP_NOTICE_SSE=false` 或网关 `sseEnabled=false`；收银台自动回退轮询；兼容保留 `/blade-desk/notice/stream` |
| **Phase 2 / Wave 2** | `MSG-BE-04`~`07`、`MSG-FE-04`~`05` | 迁移 `000044` → Nacos `BLADE_RPC` 策略更新 → `system` → `desk` → `commerce` → `gateway` → `Saber` | `commerce` 切换至 `DispatchEvent` 前保留灰度开关，异常时可切回旧 `SendTargetedNotification`；邮件通知默认关闭，逐事件启用 |
| **Phase 3 / Wave 3** | `MSG-BE-08`~`10`、`MSG-FE-06`~`07` | 迁移 `000045`–`000046` → `desk` → `gateway` → `Saber` | 按租户停用 Webhook 通道或切换 `email_digest_mode = IMMEDIATE` 即可无损降级 |

> **历史数据清理策略**：
> - `blade_desk_inbox`：保留既有 `InboxCleaner`，仅清理过期且 `is_read = true AND action_status <> 'OPEN'` 记录；
> - `blade_notif_delivery`：新增有界分批清理任务，默认保留 30 天 `SENT` / `SUPPRESSED` 记录，`FAILED` / `DEAD_LETTER` 保留 90 天；
> - `blade_notif_event_record` & `blade_notif_digest_bucket`：默认保留 30 天已终态记录。
