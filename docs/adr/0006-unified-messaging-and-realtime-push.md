# ADR 0006: 统一消息触达中台与实时推送双平面架构

- **状态**: 提议中 (Proposed)
- **日期**: 2026-12-23
- **决策人**: 架构团队、`go-blade` 与 `Saber` 维护者
- **预留关联需求编号**: `REQ-2026-061`（待评审定案后在 `Saber/doc/requirements-index.md` 正式登记）

---

## 1. 背景与上下文 (Context)

当前系统（`go-blade` + `Saber`）已经具备可工作的站内公告、个人定向收件箱（含多人协同待办消红点）、事务性邮件配置中心以及基于 `Outbox → Redis Streams → Gateway SSE` 的基础实时推送链路。但在实际运行与业务扩展中暴露出 4 类结构性痛点：

1. **渠道与领域割裂**：全租户公告与个人定向收件箱由 `service-desk`（[desk.proto](../../api/proto/desk/v1/desk.proto)）托管，事务性邮件配置与发信由 `service-system`（[mail.proto](../../api/proto/mail/v1/mail.proto)）托管；收件箱中的 `email_enabled` 开关与 `channel_mask`（位掩码 `2`）长期处于预留空置状态，站内通知与邮件通道并未打通。
2. **业务强耦合文案与补偿逻辑**：`service-commerce`（[notifier.go](../../services/commerce/internal/payment/recharge/notifier.go)）自行查询具备权限的接收人、硬编码中文标题/摘要与前端路由，并维护独立的 2 分钟 River 24 小时补偿任务。每新增一个业务通知场景都要复制同类样板代码，无法统一支持多语言、模板覆写、免打扰、频控与聚合。
3. **实时状态同步与用户通知耦合且不完整**：实时流路径仍挂在 `/blade-desk/notice/stream`，支付与直购状态变化未接入推送，前端在 `recharge-dialog.vue`、`shop.vue` 与 `direct-purchase-list.vue` 三处仍依赖 `3s/5s` `setInterval` 轮询拉取状态。
4. **长连接层缺乏收敛与差量同步**：前端未做多标签页连接复用（开 N 个标签即维持 N 条 SSE 连接），切走标签页立即断流再重连且触发 `NProgress`；服务端硬编码 5 分钟断流且无登出/禁用主动踢线能力；前端 `attempt` 在连接存活满 30 秒后清零，遇到反向代理 45～60 秒读超时会产生无限循环重连；断线后缺少 `Last-Event-ID` / 游标差量补齐协议。

---

## 2. 方案选型对比 (Options Considered)

### 2.1 实时传输协议选型

| 维度 | 方案 A：继续采用 **SSE over HTTP/2** + HTTP 上行控制（采纳） | 方案 B：全量迁移至 WebSocket | 方案 C：维持短轮询 + 局部长轮询 |
| --- | --- | --- | --- |
| 业务匹配度 | 管理端 99% 为“服务端推送、客户端偶发标记已读/切换偏好”，完美契合单向流 + REST 上行 | 双向全双工能力过剩；引入心跳、拆包、重连状态机与额外鉴权复杂度 | 空转请求多、延迟高、数据库与网关读放大明显 |
| 网关与代理兼容性 | 复用 `service-gateway` 现有 JWT/RBAC/限流/Trace/AccessLog 治理链；Nginx/K8s Ingress 只需 `proxy_buffering off`；HTTP/2 下消除每域名 6 连接上限 | 需改造代理 `Upgrade` 升级头、连接保活与独立鉴权握手逻辑 | 无需代理改造，但无实时性 |
| 演进弹性 | 保留标准协议边界，未来若出现高频双向 IM/协同文档场景可独立按需新增 WebSocket 端点 | 一次性重构成本高且收益不对等 | 无法支撑协同消红点与支付即时反馈 |

### 2.2 统一通知服务物理部署形态

| 维度 | 方案 A：独立领域包 + 独立 Proto 契约，暂托管于 `service-desk`（采纳） | 方案 B：立即拆分新独立微服务 `service-notification` | 方案 C：继续散落在 `desk` / `system` / 各业务服务 |
| --- | --- | --- | --- |
| 部署与运维成本 | 零新增进程/K8s Deployment/Nacos 组/River Schema，直接复用 `service-desk` 已有 DB、Redis、`MQBroker`、`OutboxRunner`、`river_desk` 与 `Upstreams.System` | 立即新增第 9 个服务，需新增 `river_notification` Schema、TLS/Hydra 凭据、监控与部署编排 | 无需新部署，但继续堆积技术债与重复样板 |
| 解耦与演进性 | 强制使用独立包 `services/desk/internal/notification/`、独立契约 `notification.v1.NotificationService` 与统一 `blade_notif_*` 表前缀；未来可低成本物理剥离为独立进程 | 物理边界最清晰，但当前吞吐规模下过度设计 | 无边界收敛，后续迁移成本持续上升 |

### 2.3 邮件发信归属与协作方式

| 维度 | 方案 A：保留 `service-system` 托管通道与凭据，`desk` 以 `MACHINE` 身份异步调用 `MailService.SendMail`（采纳） | 方案 B：将 `blade_mail_*` 通道表与 Keyring 整体迁入 `service-desk` |
| --- | --- | --- |
| 安全与兼容性 | 零迁移风险；`service-auth` 4 个 P0 验证码场景保持 `auth → system` 同步快道；通知中心自动继承租户策略、BrandProfile、防 SSRF、凭据加密与 `blade_mail_delivery_log` | 涉及存量密文表跨库/跨服务迁移与 `auth` 上游依赖切换，风险高且影响登录核心链路 |
| 契约改动 | 仅在 `pkg/mail` 新增 `notification.alert` / `notification.digest` 场景，并将 `mail.proto` 中 `SendMail` 的 `rpc.callers` 扩展为 `["auth", "desk"]` | 需重构大量现有邮件管理接口与权限路由 |

---

## 3. 核心架构决策 (Decision)

1. **双平面分离与统一实时通道**：
   - **实时传输平面（Realtime Transport）** 落在 `service-gateway` + `pkg/sse`，负责瞬时状态推送与连接生命周期治理；新增统一多路复用端点 `GET /blade-realtime/stream`，过渡期保留 `GET /blade-desk/notice/stream` 兼容别名。
   - **统一消息触达中台（Notification Center）** 落在 `services/desk/internal/notification/` 与独立契约 `notification.v1.NotificationService`（`logical_service: "desk"`），负责持久化消息、规则编排、模板渲染与投递审计。
2. **混合扩散存储模型**：
   - 个人定向消息与多人协同待办（`blade_desk_inbox`）采用**写扩散**（Fan-out on Write），保留唯一键幂等与 `OPEN → HANDLED` 全员消红点，新增单调游标 `sync_seq` 支持断线差量同步。
   - 全租户公告（`blade_notice`）采用**读扩散**（Fan-out on Read），新增 `blade_notice_read` 与 `blade_notif_user_state`（含 `notice_read_watermark` 实现 O(1) 全部公告标已读，并托管个人免打扰时段与时区配置）。
3. **六段式统一通知流水线与优先级车道隔离**：
   - 统一经“**接入幂等 → 受众解析 → 规则引擎（强触达白名单/偏好/免打扰/频控/Digest 聚合） → 模板与 i18n 渲染 → 分车道 River 异步投递 → 投递审计与死信重放**”执行。
   - 复用 `river_desk` 划分 4 个独立队列：`notif_realtime`、`notif_email`、`notif_webhook`、`default`，防止低优批量邮件或慢速外部 Webhook 阻塞高优站内待办与状态推送；`service-auth` 验证码保留 P0 同步直发路径，绝不与业务通知混排。
4. **业务瞬时状态直推消灭收银台轮询**：
   - 新增领域事件 `blade.commerce.payment.updated` → SSE 事件 `payment.updated`，仅携带脱敏状态摘要，由网关严格按 `SendToUser` 单播给买家；前端收银台轮询降级为仅 SSE 非 `online` 状态时的兜底机制。
5. **客户端跨标签页单连接与服务端主动踢线**：
   - 前端通过 `navigator.locks` 选主 + `BroadcastChannel` 分发实现同源多标签页仅维持 1 条 SSE 连接；跳过 `NProgress`；切后台 60s 宽限期；停滞超时 65s；连接存活 ≥ 120s 且收到 ≥ 2 帧才重置重连退避计数。
   - 服务端取消 5 分钟硬断开，改为 `min(claims.ExpiresAt, now + 30m)` + `25s` 心跳 + 单用户最大并发连接限制（默认 `8`，淘汰最老连接）；登出广播 `blade.auth.session.revoked`，删除/重置密码/禁用用户沿用 `blade.system.rbac.changed` 主动向连接推送 `session.revoked` 并立即断开。
6. **渐进式三期重构**：
   - Wave 1（传输降耗、消除轮询、差量同步与公告已读）→ Wave 2（统一通知中台、打通邮件、迁移业务方）→ Wave 3（Webhook/IM 机器人、频控与 Digest 聚合、投递审计与死信重放）。

---

## 4. 架构影响与后果 (Consequences)

### 正向影响
- **客户端资源与后端请求显著下降**：同源多标签页长连接数从 N 降至 1；正常在线时充值与直购收银台轮询请求降至 0；重连从全量拉取收敛为 `sync_seq` 差量补齐；消除反代超时引发的无限重连循环。
- **业务接入高度标准化**：新业务只需向 `NotificationService.DispatchEvent` 提交 `{event_code, vars, audience, idempotency_key}`，无需再自建接收人查询、文案拼接、多语言与 24h 补偿扫描。
- **渠道统一与企业级治理**：站内信、邮件与 Webhook/IM 机器人共享一套事件目录、偏好、免打扰、频控、聚合、脱敏审计与死信重放体系；关键安全与资金通知受强触达白名单保护。
- **严格遵守安全与数据库红线**：全部新增表满足 PostgreSQL 硬性红线（0 外键、0 业务 `CHECK`、0 触发器、0 生成列），外部 SMTP/Webhook 调用全部位于数据库事务之外且经过防 SSRF 拨号与 AES-256-GCM 凭据加密。

### 权衡与约束
- **短期仍依赖 `service-desk` 部署单元**：若未来某单租户通知吞吐急剧增长，需基于 `notification.v1.NotificationService` 与 `blade_notif_*` 独立表组将其拆分至 `service-notification` 并迁移专属 River Schema。
- **单机 Memory MQ 仅限开发与单测**：跨副本广播与 `session.revoked` 主动踢线在生产环境必须依赖 Redis Streams，且反向代理必须关闭 SSE 缓冲（`proxy_buffering off`）。
- **契约与策略发布纪律**：新增 `notification.proto`、扩展 `mail.proto` 与 `system.proto` 后，须执行 `sync-rpc-policies.go`、`gen-gateway.go`、`gen-openapi.go`，并按输出清单发布 Nacos `BLADE_RPC` 策略后滚动重启受影响服务。

---

## 5. 演进路线与关联文档 (References)

- **详细技术设计方案**：[messaging-system-design.md](../messaging-system-design.md)
- **后端工单规划**：[messaging-work-orders.md](../messaging-work-orders.md)（`MSG-BE-01` ~ `MSG-BE-10`）
- **前端工单规划**：`Saber/doc/guide/messaging-work-orders.md`（`MSG-FE-01` ~ `MSG-FE-07`）
- **前置架构决策**：[ADR 0002 多驱动消息队列架构](0002-multi-driver-message-queue-architecture.md) · [ADR 0005 契约驱动网关与 RPC 策略](0005-proto-contract-driven-gateway-and-rpc-policy.md)
- **历史基线文档**：[资源管理与公告实时通知](../resource-management-and-notifications.md)
