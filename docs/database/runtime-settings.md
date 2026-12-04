# 运行时受管配置数据库迁移与发布回退说明

迁移 `000035` 和 `000036` 为 `blade_param` 补齐受管配置的租户内唯一约束、并发版本号、变更审计表 `blade_setting_audit` 以及 `/vpn/settings` 独立菜单与读写精确权限种子。新装数据库使用 `deploy/sql/01_schema.sql` 与 `deploy/sql/02_seed_data.sql`，升级从已完成的 `000034` 继续。

## 1. 数据模型与隔离结构

1. **`blade_param` 受管扩展列**：
   - `lock_version bigint NOT NULL DEFAULT 0`：创建显式配置行时初始版本记为 `1` 并在每次实际值变更提交后原子递增，供管理写路径执行 CAS 乐观并发控制。
   - `managed_key varchar(100) COLLATE utf8mb4_bin GENERATED ALWAYS AS (...) STORED` + 唯一索引 `uk_param_tenant_managed_key (tenant_id, managed_key)`：仅当 `is_deleted = 0` 且将制表符/换行归一化、去首尾空白并转小写后命中 `settings.%` 时写入存储生成列，保证同租户有效受管键严格唯一，普通系统参数与已删历史行保持兼容。
2. **`blade_setting_audit` 审计表**：
   - 租户级仅追加记录，包含主键 `id`、核心业务审计字段（`setting_key`、`storage_key`、`param_id`、`before_source`、`before_value`、`after_source`、`after_value`、`before_version`、`after_version`、`operator_user_id`、`operator_dept_id`、`operator_account`、`trace_id`）、`tenant_id` 与 `create_time`。
   - 每次有效显式修改与 `blade_param` 更新/插入在同一 MySQL 本地事务内提交，任一步失败则整体回滚，确保无半成品状态。
3. **`blade_menu` / `blade_role_menu`（迁移 `000036`）**：
   - 新增独立菜单 `1123598815738681324`（`/vpn/settings`、`views/vpn/settings`）及动作权限 `1123598815738681325`（`vpn:settings:view`）与 `1123598815738681326`（`vpn:settings:edit`），仅初始授权给平台种子管理员角色 `1123598816738675201`，其他租户与角色按需显式授权。

## 2. 上线前数据库预检

应用 `000035` 之前必须备份数据库，并执行只读前置检查脚本 [000035_managed_param_precheck.sql](../../deploy/sql/precheck/000035_managed_param_precheck.sql)：

1. 核查 `blade_param` 中是否已存在 `is_deleted = 0 AND param_key LIKE 'settings.%'` 的重复（`(tenant_id, param_key)` 出现多次），存在时必须人工确认保留哪条后停用多余记录，否则创建 `uk_param_tenant_managed_key` 会失败。
2. 核查是否已有存量 `settings.%` 记录出现 `is_deleted = 1` 或布尔值非 `"true"`/`"false"` 的历史异常数据。

## 3. 推荐滚动发布顺序

1. **数据库预检与迁移**：备份目标库并确认历史迁移已达 `000034` → 执行 `000035_managed_param_precheck.sql` → 应用 `000035_managed_param_storage.up.sql` 与 `000036_vpn_settings_menu.up.sql`。
2. **凭证挂载与 `System` 服务上线**：
   - 为 `service-vpn` 生成独立 32 字节随机 Base64URL 服务凭证，并分别配置给 `System`（`RuntimeSettings.Callers` 白名单仅授予命名空间 `vpn`）和 `VPN`（`Settings.CredentialFile`）。
   - 先发布新版 `System`，验证其 Redis 缓存连接、`GetRuntimeSetting` / `GetManagedSetting` / `UpdateManagedSetting` 及 `ListParams`/`SaveParam`/`DeleteParams` 隔离正常。
3. **发布 `VPN` 服务**：
   - 新版 `VPN` 启动后，新运营发放将通过 `ReadAuthoritative` 向 `System` 校验 `vpn.subscription.operator_grant_enabled`（默认缺省生效值 `true`，无需先写库）；若凭证错配或 `System` 不可用，新运营发放 fail-closed 返回 `503`。
4. **发布 `Gateway` 与 `Saber`**：
   - 发布 `Gateway` 开放 `GET/POST /blade-vpn/settings/operator-grant` 与 `48304` 业务错误码透传。
   - 发布 `Saber` 前端产物，为需要管理开关的租户管理员按需授予 `/vpn/settings`、`vpn:settings:view`、`vpn:settings:edit`。

## 4. 共存兼容与回退恢复

- **旧版共存窗口**：应用 `000035`、`000036` 后，未升级的 `System`/`VPN` 副本仍可读写原有 `blade_param` 非受管参数；新版 `System` 在滚动窗口期即可隔离 `settings.*` 键，防止旧系统参数接口误改。
- **紧急回退方案**：
  - 如需回退应用二进制版本，**保留已应用的 `000035`、`000036` 表结构、唯一索引、菜单和审计记录，不做破坏性 `DROP` 回滚**。
  - 若回退前有租户被显式设置为 `false` 而旧版本不支持运营发放开关或需先恢复默认行为，必须在停止新版后台写入后，由运维核对清单再决定是否通过显式升级操作或受控脚本将目标租户值更新为 `true` 并保留版本递增记录；切勿直接物理删除或篡改 `blade_setting_audit` 历史行。
- **故障隔离特性**：`Gateway` 的 `/blade-vpn/settings/*` 鉴权与执行只依赖 `System` / `SettingsService`，即使 `VPN` 服务暂时故障或下线，管理员依然可以在「VPN 设置」页面切换止损开关。

[000035 迁移脚本](../../deploy/sql/migrations/000035_managed_param_storage.up.sql) · [000036 菜单权限脚本](../../deploy/sql/migrations/000036_vpn_settings_menu.up.sql) · [前置检查 SQL](../../deploy/sql/precheck/000035_managed_param_precheck.sql) · [新业务接入指南](../runtime-settings-guide.md)

## 5. 二期存量切换与回退

迁移 000037 幂等添加商城设置菜单及两个动作。初始角色关联限平台种子管理员，SQL 全量种子与升级脚本同步。运行时配置值使用已有租户键、版本和审计结构。 [000037 迁移](../../deploy/sql/migrations/000037_commerce_settings_menu.up.sql)

| 顺序 | 执行人 | 核对项与验收信号 |
| --- | --- | --- |
| 1. 准备 | 运维、授权运营 | 清点经营租户、旧 `SalesEnabled`、已售 SKU、在途任务及旧版回退配置。运营逐租户确认目标状态。新装缺省停售。目标或启售条件待定时安排停售窗口。 |
| 2. 迁移与 System | 运维 | 从 000036 应用 000037，核对菜单及角色关联。发布支持全部新键的 System，核对各副本的命名空间、明确租户名单及配对文件。 |
| 3. 存量初值 | 授权运营 | 经新版设置管理入口按权威版本保存逐租户初值，确认当前源为 tenant，核对版本及审计。准备挂载后再升级 Commerce 和 VPN。公开发布菜单前确认 Saber 已具备组件。 |
| 4. 业务切流 | 运维、验收人 | 验证流量只发往遵守授权状态的副本。混合版本时隔离旧消费者，或用经确认的旧配置与停售窗口控制业务流量。核对历史任务派发与回查持续可用。 |
| 5. 恢复或回退 | 运维、授权运营 | 按获准状态同步旧版商城 YAML 值后才恢复旧流量。保留受管记录、版本、审计、已成交任务和履约凭证。若仍需暂停 VPN 新接单，继续使用执行该闸门的 VPN 副本，直到验证替代措施。 |

隔离验收注入 Redis 失效重试耗尽，验证失败日志或指标、权威拦截和 TTL 到期恢复。确认受保护设置路由在 System 不可用或权限提前拒绝时仍带 `no-store`。500ms 为商城锁内读取初始预算，目标环境需验证配置服务延迟及超时回滚。正式启售须验证并发及重复确认未交付只冲正一次，待核实时继续保持原积分结算。 [发布验收工单](../../.scratch/runtime-settings-phase2/issues/07-integration-acceptance-and-docs.md)