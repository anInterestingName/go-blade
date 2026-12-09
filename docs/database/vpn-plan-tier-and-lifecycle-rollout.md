# VPN 套餐等级与订阅生命周期升级发布与回滚手册

本手册对应 PostgreSQL 迁移 `000034`（[000034_vpn_plan_tier_and_lifecycle.up.sql](../../deploy/sql/postgresql/migrations/000034_vpn_plan_tier_and_lifecycle.up.sql)）及 `vpn`、`commerce`、`gateway`、`Saber` 全链路升级，覆盖套餐分档（`tier`）、升档折抵报价锁、预约降档、LIFO 未生效续期回退、两阶段幂等流量重置（`/reset`）及存量认领入口隐藏。

---

## 1. 变更范围与已锁定业务规则

### 1.1 数据库与服务变更范围

| 组件 | 核心变更 |
| --- | --- |
| **PostgreSQL 迁移 `000034`** | 1) 从 `blade_role_menu` 收回 `vpn:account:bind`（`id = 1123598815738681304` / `code = 'vpn_account_bind'`）角色授权；<br>2) `blade_vpn_plan` / `blade_vpn_plan_version` 新增 `tier` 列及部分索引 `idx_vpn_plan_tier`；<br>3) `blade_vpn_subscription` 新增 `plan_tier`、`change_type`、`source_subscription_id`、`superseded_by_id`、`superseded_at`、`cancel_state`、`cancelled_at`、`cancel_reason`、`reset_state`、`reset_pre_offset` 及索引 `idx_vpn_sub_source_change`、`idx_vpn_sub_pending_downgrade`、`idx_vpn_sub_cancel_state`；<br>4) `blade_commerce_order` 新增 `original_points`、`credit_points`、`credit_source_order_id`、`credit_source_subscription_id`、`credit_detail_json`、`upgrade_credit_locked`、`vpn_change_action` 及索引；<br>5) `blade_commerce_direct_purchase` 新增 `original_points`、`credit_points`、`credit_source_*`、`quote_expires_at`、`vpn_change_action`；<br>6) `blade_commerce_settlement` 放开 `asset_entry_id` 可空以支持 0 实付全额折抵升档，改建部分唯一索引 `uq_c_settlement_entry_active`；<br>7) 新建 5 分钟报价锁表 `blade_commerce_upgrade_quote` 及过期清理部分索引 `ix_c_upgrade_quote_expired_cleanup`（`(tenant_id, expires_at, id) WHERE consumed_order_id IS NULL`）。 |
| **`vpn` 服务** | 套餐支持整数等级 `tier`（0..1000000）；`PreviewPurchase` 裁决续费/升档/降档及阻断原因，并在跨续期周期边界（`starts_at <= now < expires_at` 且 `traffic_state = 0`）阻断过早升档；两阶段幂等 `POST /api/user/{u}/reset`（`reset_pre_offset` 防超时重放二次清零）与干净配额写入；`Upgrade` 事务释放旧槽位并交付新订阅（`superseded` 视图返回 `superseded_at`）；`CancelFulfillment` 支持取消待生效降档与 LIFO 回退未生效续期（异步 `reconcileCancellingRenewal` 与 `fulfillment()` 统一回传 `failure_code = 'buyer_cancelled'` / `NotDelivered`）；`CancelMyPendingDowngrade` 明确拦截商城订单降档预约以防止绕过退款。 |
| **`commerce` 服务** | 5 分钟报价单 `blade_commerce_upgrade_quote` 与 `CalculateUpgradeCredit`（`min(剩余时间比, 剩余流量比)` 纯整数折抵，链式升档按源升档单 `original_points` 计算残值）；支持 `preview_only=true` 只读试算不写库；`balance_pay_enabled = false` 时仅放行 `payable_points == 0` 的 0 元全额折抵升档；并发双升档单槽冲突拦截（`48219`）；原单 `upgrade_credit_locked` 封锁退款（`48240`）；直付升档超时兜底 `FALLBACK_CREDITED`（`QUOTE_EXPIRED`）；履约 Worker 每小时有界分批清理过期超过 24 小时且未消费的报价单；新增 `CancelMyVPNOrder` 及 `48239`–`48245` 业务码收敛。 |
| **`gateway` 服务** | 新增 `POST /blade-commerce/me/orders/cancel-vpn`、`POST /blade-vpn/subscriptions/mine/cancel-downgrade` 契约路由，`GET /blade-commerce/shop/preview` 支持 `preview_only` 布尔参数，透传预览/订单/订阅生命周期字段与错误码。 |
| **`Saber` 前端** | 隐藏「VPN 账户」存量认领入口与按钮；套餐管理支持配置 `tier`；商城货架卡片预取使用 `preview_only=true` 只读估值（弹窗确认时才落库 5 分钟报价锁），展示升档折抵明细、5 分钟倒计时、0 元全额折抵在禁用余额策略下的直达路径、降档生效提示及阻断引导；「我的订阅」与「我的订单」支持取消待生效降档、LIFO 退未生效续期及查看折抵/替代状态。 |

### 1.2 三条已锁定业务规则

1. **降档下周期生效且禁叠变更**：高档订购低档（`target_tier < current_tier`）生成 `change_type = 'downgrade'` 预约记录，排在当前已承诺服务到期日之后生效，当期 Marzban 面板流量与到期时间不受影响；待生效降档存在期间（`cancel_state = 0 AND status = 1 AND expires_at > now`），任何续费、升档或再次降档预览/下单均被拦截（`downgrade_pending` / `48242`），须先取消待生效降档并原路退回站内余额后方可重新变更。
2. **有未生效续期先退再升（LIFO）**：当前主订阅存在尚未生效的直接续期周期（`starts_at > now` 且未消费）时，直接升档会被拦截并返回 `pending_renewals_must_refund`（`48241`）及倒序 `pending_renewal_order_ids`；用户须按**后进先出（LIFO）**尾序先退最后一笔未生效续期，违反尾序（或存在待生效降档未取消）将分别被 `48243`（`must_cancel_latest_renewal_first` / `lifo_required`）或 `48244`（`cancel_downgrade_first`）拦截；每退一笔均同步缩回 Marzban `expire` 并单事务原路退回余额。
3. **存量认领隐藏并收回权限**：前端 `Saber` 移除存量认领操作入口与弹窗，数据库迁移 `000034` 从 `blade_role_menu` 移除 `vpn_account_bind` 角色菜单授权；**严禁删除**后端历史接口与既有账户归属数据，保证存量历史订单、已认领账户查询与订阅履约完全兼容。

---

## 2. 发布前置准备

1. **暂停商城 VPN 新单入口**：
   - 在系统运行时设置中关闭 `vpn.subscription.commerce_fulfillment_enabled`（暂停新的商城 VPN 履约受理与下单预检），视变更窗口需要可同步关闭 `commerce.payment.direct_pay_enabled` 与 `vpn.subscription.operator_grant_enabled`。
   - 等待在途商城履约任务与支付回调消化完成（建议观察 1–2 分钟）。
2. **备份 PostgreSQL 数据库**：
   - 执行全库逻辑/物理备份（覆盖 `public` Schema、迁移记录表 `blade_postgresql_schema_migrations` 及全部独立 River Schema），留存回滚基线校验和。
3. **清理或核查在途认领与写入任务**：
   - 执行下方只读核查 SQL，确认发布窗口内无未收敛的人工写操作、存量认领或正在执行中的订阅任务：

   ```sql
   -- 1) 核查在途 VPN 账户操作（1=queued, 2=sending, 3=uncertain）
   SELECT tenant_id, action, status, count(*)
   FROM blade_vpn_account_operation
   WHERE is_deleted = 0 AND status IN (1, 2, 3)
   GROUP BY tenant_id, action, status;

   -- 2) 核查在途 VPN 订阅开通/续期任务（1=queued 含到点未执行, 2=sending, 3=uncertain, 4=confirming）
   SELECT tenant_id, status, count(*)
   FROM blade_vpn_subscription
   WHERE is_deleted = 0 AND status IN (2, 3, 4)
   GROUP BY tenant_id, status;

   -- 3) 核查存量已发布 VPN 套餐当前状态（迁移前确认编码与发布版本）
   SELECT tenant_id, id, code, status, published_version_id
   FROM blade_vpn_plan
   WHERE is_deleted = 0
   ORDER BY tenant_id, id;
   ```

---

## 3. 严格发布顺序

必须严格按下列 7 个阶段顺序发布，严禁跨阶段并发上线导致旧版代码读取未迁移列或新版前端调用旧版接口：

1. **阶段 1：执行 DB 迁移 `000034` 并校验红线与清单**
   - 确认迁移文件 `deploy/sql/postgresql/migrations/000034_vpn_plan_tier_and_lifecycle.up.sql` 就位，使用部署迁移器执行全库升级并验证 `public` 零外键 / 零 `CHECK` / 零非内部触发器 / 零生成列架构红线与表清单：
     ```powershell
     # 设置目标库 DSN（示例）
     $env:BLADE_MIGRATION_DSN = "postgres://<user>:<password>@<host>:5432/blade_go?sslmode=require"
     go run ./scripts/cmd/migrate -dir deploy/sql/postgresql/migrations
     ```
   - 运行结构校验与隔离集成门禁（如在预发/CI 环境验收）：
     ```powershell
     go test -tags=integration -count=1 ./services/commerce/internal/schema
     ```
   - 确认 `blade_postgresql_schema_migrations` 已记录版本 `000034`，且 `blade_role_menu` 中已不存在 `vpn_account_bind` 授权。
2. **阶段 2：升级 `vpn` 服务**
   - 滚动/替换发布新版本 `vpn` 服务实例，确认 `/healthz/ready` 就绪探针与 Marzban v0.8.4 面板探测正常。
3. **阶段 3：升级 `commerce` 服务**
   - 发布新版本 `commerce` 服务实例，验证 `blade_commerce_upgrade_quote` 可读写且对 VPN `FulfillmentService`（含 `PreviewPurchase`、`CancelFulfillment`、`GetBuyerFulfillmentActions`）gRPC 连通正常。
4. **阶段 4：升级 `gateway` 服务**
   - 发布新版本 `gateway` 服务，确认新增路由 `/blade-commerce/me/orders/cancel-vpn` 与 `/blade-vpn/subscriptions/mine/cancel-downgrade` 注册成功，并与 Nacos 路由配置一致。
5. **阶段 5：发布 `Saber` 前端**
   - 构建并发布包含工单 #1（隐藏认领入口）与工单 #7（套餐 `tier`、升/降档交互、取消续期/降档）的 `Saber` 静态产物，刷新边缘缓存。
6. **阶段 6：运营配置套餐 `tier`**
   - 平台/租户运营登录 Saber「VPN 套餐」页面，为所有参与跨套餐升降档的在售套餐**编辑草稿并发布**整数 `tier`（如基础版 `10`、标准版 `20`、专业版 `30`）。
   - **重要提示**：未配置（仍为默认 `tier = 0`）的套餐**不参与**跨套餐升级或降级，购买其他套餐时仍按 `plan_conflict` 拦截。
7. **阶段 7：恢复销售开关**
   - 完成冒烟验收清单（第 4 节）核验后，重新开启 `vpn.subscription.commerce_fulfillment_enabled`（及按需开启 `commerce.payment.direct_pay_enabled`），恢复正式对外售卖。

---

## 4. 冒烟验收清单（#1–#7 核心指标与核查 SQL）

正式放量前，在灰度/测试租户账号上依次完成以下 7 项冒烟验收，并执行 SQL 与日志核查：

| 序号 | 验收场景 | 核心验收指标与预期结果 | 数据库 / 日志核查 SQL |
| --- | --- | --- | --- |
| **#1** | **同档续费次月 `/reset` 重置** | 消耗部分流量后同档续费，推进至次月边界时 Marzban 收到 1 次 `POST /api/user/{u}/reset` 且 `data_limit` 写入干净配额，我的订阅展示 `usedBytes=0`。 | `SELECT id, reset_state, reset_pre_offset, traffic_state, quota_bytes, usage_baseline FROM blade_vpn_subscription WHERE tenant_id = '<tid>' AND renewal_subscription_id IS NOT NULL ORDER BY id DESC LIMIT 5;`（`reset_state = 2`, `traffic_state = 2`, `usage_baseline = 0`） |
| **#2** | **`/reset` 超时幂等防重复清零** | Marzban 清零但响应超时、用户新周期立刻产生新流量后，Worker 重试判定 `lifetime_used_traffic - used_traffic > reset_pre_offset`，不再发第二次 `/reset`，新流量不被误清。 | 日志检索 `event = "vpn.traffic.worker_failed"`（`stage = "traffic_reset_account"`）后紧随重试完成且无二次 `/reset`；表内 `reset_state` 由 `1` 收敛为 `2`。 |
| **#3** | **升档折抵、并发双升档与 `48240` 封锁** | 预览生成 5 分钟报价锁；并发双升档仅 1 笔成功（另 1 笔 `48219`）；升档后原单 `upgrade_credit_locked = true`，调取消/退款均被 `48240` 拦截；Marzban 切换高档配额。 | `SELECT id, original_points, credit_points, total_points, credit_source_order_id, upgrade_credit_locked, vpn_change_action FROM blade_commerce_order WHERE tenant_id = '<tid>' ORDER BY id DESC LIMIT 5;` 及 `SELECT quote_token, consumed_order_id, expires_at FROM blade_commerce_upgrade_quote WHERE tenant_id = '<tid>' ORDER BY id DESC LIMIT 5;` |
| **#4** | **LIFO 回退未生效续期后再升档** | 存在 2 笔未生效续期时升档返回 `48241` + `pending_renewal_order_ids`；先退第 1 笔报 `48243`；按尾序退第 2、第 1 笔时 Marzban `expire` 逐次缩回、余额原路退回且重复调用不双退；随后升档成功。 | `SELECT id, order_id, cancel_state, cancelled_at, cancel_reason, starts_at, expires_at FROM blade_vpn_subscription WHERE tenant_id = '<tid>' AND cancel_state > 0 ORDER BY id DESC LIMIT 10;`（`cancel_state = 2`）及 `SELECT source_type, source_id, delta FROM blade_commerce_asset_entry WHERE tenant_id = '<tid>' AND source_type = 'REVERSAL' ORDER BY id DESC LIMIT 10;` |
| **#5** | **降档排期、禁叠变更、取消与到期切换** | 高档买低档排入下周期且当期配额/到期不受影响；期间续费/升档/再降档报 `48242`；取消降档立即退款；到期后触发 `/reset` 并干净切换低档配额。 | `SELECT id, plan_tier, change_type, status, cancel_state, starts_at, expires_at FROM blade_vpn_subscription WHERE tenant_id = '<tid>' AND change_type = 'downgrade' ORDER BY id DESC LIMIT 5;` |
| **#6** | **直付升档报价过期兜底入余额** | 创建直付升档支付单，超过 `quote_expires_at`（5 分钟）后收到实收回调，自动落入 `FALLBACK_CREDITED`（`fallback_reason = 'QUOTE_EXPIRED'`），实付金额安全转入站内余额，原单未锁定、原订阅未改。 | `SELECT id, intent_state, fallback_reason, order_id, quote_expires_at, vpn_change_action FROM blade_commerce_direct_purchase WHERE tenant_id = '<tid>' AND vpn_change_action = 'upgrade' ORDER BY id DESC LIMIT 5;` |
| **#7** | **存量认领隐藏与权限收回** | Saber「VPN 账户」页不再展示认领按钮/弹窗，现有账户查询与增改配额正常；数据库 `vpn:account:bind` 角色授权为 0 条；全库架构红线校验为 0 违规。 | `SELECT count(*) FROM blade_role_menu rm JOIN blade_menu m ON m.id = rm.menu_id WHERE m.id = 1123598815738681304 OR m.code = 'vpn_account_bind';`（结果必须为 `0`） |

---

## 5. 分场景回滚方案与不可逆边界说明

### 5.1 不可逆边界与红线约束

- **禁止破坏性回退 `000034` 结构**：`000034` 为纯增量加列/建表迁移（`ADD COLUMN IF NOT EXISTS`、`CREATE TABLE IF NOT EXISTS`）与授权清理。一旦升级后产生任何升档折抵、报价单、降档预约或 `reset_pre_offset` 数据，**严禁**执行 `DROP COLUMN` 或 `DROP TABLE` 删除 `000034` 列与 `blade_commerce_upgrade_quote` 表，以免丢失资金折抵凭证与在途补偿上下文。
- **旧版代码向后兼容前提**：若尚未恢复放量且无新业务数据写入，可按备份恢复整库；若已有新订单或取消/重置状态产生，**必须保留 `000034` 数据库结构**，通过先止血关开关、再回退应用或前向热修复解决。

### 5.2 分场景回滚步骤

| 故障场景 | 处置与回滚步骤 |
| --- | --- |
| **场景 A：阶段 1 DB 迁移 `000034` 执行失败或红线校验不通过** | `000034` 在事务中执行，失败会自动回滚。保持开关关闭状态，核对迁移日志与失败原因；若在部分人工干预后需恢复原状，从发布前 PostgreSQL 备份还原后重新验证。 |
| **场景 B：仅 `vpn`/`commerce` 升级后出现接口或履约异常（尚未恢复销售）** | 1) 保持 `vpn.subscription.commerce_fulfillment_enabled = false` 与 `commerce.payment.direct_pay_enabled = false`；<br>2) 按第 5.3 节先核查并收口所有 `cancel_state = 1` / `reset_state = 1` / `status IN (2,3,4)` 在途任务；<br>3) 将 `vpn`、`commerce`、`gateway` 回滚至上一稳定版本镜像（保留 `000034` 库结构），待问题修复后前向再发。 |
| **场景 C：已放量后发现套餐 `tier` 配置错配（如高低档反置）** | 1) **立即关闭** `vpn.subscription.commerce_fulfillment_enabled = false` 阻断新单继续按错误 `tier` 预览/下单；<br>2) 在 Saber「VPN 套餐」修正 `tier` 并发布新版本；<br>3) 对已产生的错配升/降档订单，按客户沟通结果对未生效降档执行取消退款，或人工核算差价补偿；<br>4) 复核无误后重新开启销售开关。 |
| **场景 D：`Saber` 前端发布异常导致页面报错或交互阻断** | 保持后端与 DB 不变（后端接口向后兼容），立即将 `Saber` 静态资源回滚至上一稳定版本构建产物并刷新 CDN 缓存；若涉及存量认领入口回流风险，须确认 `000034` 对 `vpn:account:bind` 的授权清理已生效（服务端兜底拒绝）。 |

### 5.3 在途 `cancelling` / `reset_pending` 任务收口处理

回滚或停服维护前，必须核查并收口以下两类半状态任务，严禁在途任务悬空：

```sql
-- 查询未收口的异步取消续期任务（cancel_state = 1: cancelling）
SELECT id, tenant_id, owner_user_id, order_id, panel_key, starts_at, expires_at, lease_token, update_time
FROM blade_vpn_subscription
WHERE is_deleted = 0 AND cancel_state = 1;

-- 查询未收口的流量重置任务（reset_state = 1: reset_pending）
SELECT id, tenant_id, owner_user_id, panel_key, reset_pre_offset, traffic_state, traffic_next_attempt, lease_token, update_time
FROM blade_vpn_subscription
WHERE is_deleted = 0 AND reset_state = 1;

-- 查询对应商城处于 REFUND_PENDING（Processing 且 resource_id 已清空或待轮询）的履约任务
SELECT t.id AS task_id, t.tenant_id, t.order_id, t.buyer_id, t.state, t.resource_id, t.next_attempt
FROM blade_commerce_fulfillment_task t
WHERE t.state = 1 AND t.resource_id = ''
  AND EXISTS (
      SELECT 1 FROM blade_commerce_order o
      WHERE o.tenant_id = t.tenant_id AND o.id = t.order_id AND o.vpn_change_action IN ('renew', 'downgrade')
  );
```

- **收口原则**：
  1. 对于 `cancel_state = 1`（`cancelling`）：保持新版 `vpn` 后台 Worker 与 `commerce` 履约 Worker 短暂运行并放通目标 Marzban 面板网络，Worker 会自动调用 `reconcileCancellingRenewal` 将 Marzban `expire` 缩回至 `starts_at` 并推进 `cancel_state = 2`（同步写入 `failure_code = 'buyer_cancelled'`），随后商城 Worker 轮询到 `NotDelivered` 后自动执行单事务全额退积分（不重复退款）。若面板永久不可达，需人工登录面板核实 `expire` 后再修正状态并补偿积分。
  2. 对于 `reset_state = 1`（`reset_pending`）：保持新版 `vpn` Worker 运行，其重连 Marzban 后会通过 `lifetime_used_traffic - used_traffic > reset_pre_offset` 自动判重并收口为 `reset_state = 2` 与干净配额写入，绝不会重复清零用户新周期流量；收口完成后再执行停服或应用切换。
  3. 对于过期升级报价单（`blade_commerce_upgrade_quote`）：商城 `servicefulfillment.Worker` 每小时自动按租户分批物理删除过期超过 **24 小时** 且 `consumed_order_id IS NULL` 的历史报价单（保留 24 小时宽限期以确保延迟直付回调仍能精确归因 `QUOTE_EXPIRED` 退回余额）。

---

## 6. 隔离 PostgreSQL 18 集成与自动化验收结果（2026-12-09）

已在独立隔离 `postgres:18-alpine` 容器上完成全量迁移与端到端实库验收（0 SKIP、0 FAIL）：

- **Schema 与迁移门禁**：`services/commerce/internal/schema`（含 `postgres_manifest.json` 校验、`000034` 索引 `ix_c_upgrade_quote_expired_cleanup` 与全库红线检查）及 `scripts/internal/migrateverify`（含 `TestVPNLifecycleMigration_000034_StaticAndRedlines` 与 `TestVPNLifecycleMigration_000034_PostgreSQLUpgradeAndBackfill` 从 `000033 -> 000034` 增量回填、`0` 元结算部分唯一索引与幂等重跑验证）全部通过。
- **VPN & Commerce & Gateway 双 Worker 实库端到端**：
  - `TestPostgreSQLVPNLifecycleScenarios` 场景 1–7 全部通过（涵盖次月 `/reset`、`/reset` 丢包重试不二次清零、升档折抵报价锁与并发双升档 48219 及原单 48240 封锁、LIFO 回退未生效续期 48241/48243、降档排期 48242 与取消退款、异步 `CANCELLING -> CANCELLED` 双 Worker 自动退款闭环、续期跨期未翻滚边界 `account_pending` 拦截、`preview_only=true` 只读试算以及链式升档按原价 `original_points` 计算）。
  - `TestPostgreSQLCommerceVPNLifecycle`（直付升档 `QUOTE_EXPIRED` 自动退余额、并发双升档与双 48240 拦截）与 `services/commerce/internal/servicefulfillment`（PG `FOR UPDATE SKIP LOCKED` 并发认领与 24h 过期报价清理）全部通过。
