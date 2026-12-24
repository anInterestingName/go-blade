# PostgreSQL 迁移数据库盘点

盘点基于 2026-11-25 工作区中的 Go 服务、MySQL 建库快照、版本化迁移和部署清单。`go.work` 有八个服务模块，Auth、System、Desk、Resource、AI、Commerce、VPN 使用业务数据库，Gateway 通过 RPC 访问数据并向队列发布审计和异常事件。Hydra 保持独立建库、迁移及恢复边界。 [工作区](../../go.work) · [Gateway 事件装配](../../services/gateway/internal/svc/servicecontext.go) · [Hydra 编排](../../deploy/docker-compose/docker-compose.hydra.yaml)

## MySQL 基线与建库路径

- 在隔离 MySQL `8.0.43` 中，用 `go run ./services/commerce/cmd/migrate` 从空库执行并复跑 `000001` 至 `000039`，39 条历史记录与脚本 SHA-256 一致。另用 MySQL 客户端执行快照和种子。增量库有 59 张表（含 `blade_schema_migrations`），快照库有 56 张表。两个业务差集表 `blade_auth_client_operation` 与 `blade_report_design_session` 均有运行时写入。`000039` 的 SHA-256 为 `b86d9bec04cf265cf2b231701c5cd0c31ac2f62ee51edb497c22a43c8d599d74`。 [快照](../../deploy/sql/01_schema.sql) · [客户端操作](../../deploy/sql/migrations/000013_clients_and_email_login.up.sql) · [报表设计会话](../../deploy/sql/migrations/000014_report_catalog.up.sql) · [部署迁移命令](../../services/commerce/cmd/migrate/main.go)
- 最小 Compose 通过容器初始化挂载快照和种子。Kubernetes 先执行 `commerce/cmd/migrate`，空库版本化路径从 `000001` 执行。`000001` 只有 DDL，`02_seed_data.sql` 另建立默认租户、角色、部门和演示用户。后续迁移中的角色授权 `INSERT … SELECT` 依赖已有角色，比较两套路径时必须同时检查种子及授权实际结果。 [最小 Compose](../../deploy/docker-compose/minimal.yml) · [部署说明](../../deploy/README.md) · [初始迁移](../../deploy/sql/migrations/000001_init_core_schema.up.sql) · [快照种子](../../deploy/sql/02_seed_data.sql) · [版本化授权示例](../../deploy/sql/migrations/000039_vpn_menu_group.up.sql)
- 两库共同表的引擎、表排序规则、外键规则和 CHECK 一致。目录中有 86 条索引列差异，涉及索引命名、辅助索引和两条仅在单侧存在的唯一约束。`blade_tenant.uk_tenant_id` 仅快照存在，`blade_oss.active_tenant` 与 `ux_oss_active_tenant` 仅增量存在。371 条列目录差异中，323 条仅注释不同，30 条涉及列顺序，17 条涉及实际属性，另有 `active_tenant` 只在增量中。实际属性包括快照的 16 个 `ON UPDATE CURRENT_TIMESTAMP` 及 `blade_user.post_id` 的 NULL 约束差异。工单 03 逐项记录保留的语义，并结合存量目录确定 NULL 的转换规则。 [快照](../../deploy/sql/01_schema.sql) · [资源管理迁移](../../deploy/sql/migrations/000011_batch5_resource_management.up.sql) · [岗位字段迁移](../../deploy/sql/migrations/000012_add_user_post_ids.up.sql)
- 增量落库后有 128 条菜单、16 条字典和 1 条参数，租户、用户、角色、角色菜单为空。快照加种子有 154 条菜单、27 条字典、3 条参数、1 个租户、1 个用户、2 个角色和 131 条角色菜单。两个入口对 VPN 分组和五个直接子菜单的父项与顺序一致。工单 03 需要明确 PostgreSQL 生效的角色权限与各环境初始化数据。 [快照种子](../../deploy/sql/02_seed_data.sql) · [VPN 分组迁移](../../deploy/sql/migrations/000039_vpn_menu_group.up.sql)
- 2026-11-25 历史快照说明：本盘点记录切换前 MySQL 基线（`deploy/sql/` 与 `services/commerce/cmd/migrate` 已于后续清理并迁出为 `scripts/cmd/migrate`）；当期结构比对脚本与 JSON 产物仅保留于本地归档目录，未纳入 Git。

## 表、写入归属与约束

下表列出版本化入口声明的全部 58 张表和迁移历史表。租户范围指业务访问边界。关系表、日志、快照、凭证及技术状态另标其用途。索引列以 MySQL 快照及相应历史 DDL 中的关键路径为依据，精确结构以实库目录对照为准。 [快照](../../deploy/sql/01_schema.sql) · [迁移目录](../../deploy/sql/migrations)

### System、Auth 与公共组件

| 表 | 写入归属及范围 | 迁移时核对的约束与索引 |
| --- | --- | --- |
| `blade_tenant` | System，全局租户目录，租户插件豁免 | `tenant_id` 全局唯一，逻辑删除索引，会话租户安全修订字段。 |
| `blade_user` | System 管理账号资料、权限和状态，Auth 注册、邮箱绑定及改密，租户业务表 | `tenant_id, active_account` 与全局 `active_email` 唯一，存在大小写、空白、历史邮箱和逻辑删除边界，辅助索引覆盖租户账号和部门。 |
| `blade_dept` | System，租户业务表 | 租户与父部门查询、删除过滤，树完整性由应用验证。 |
| `blade_role` | System，租户业务表 | 租户与角色别名索引，数据范围字段与授权联合判断。 |
| `blade_menu` | System，全局菜单及权限点 | 父项、权限代码和未删除过滤，角色授权由关联表表达。 |
| `blade_role_menu` | System，租户角色到全局菜单的关系表 | 角色和菜单分别有索引，关联租户由关联角色及访问路径保证。 |
| `blade_dict` | System，全局字典 | 父项、字典码及逻辑删除索引。 |
| `blade_post` | System，租户岗位目录 | 租户和岗位编码索引，用户岗位引用与删除路径同步核实。 |
| `blade_region` | System，全局区划 | 自然主键 `code`，父编码和未删除查询。 |
| `blade_top_menu` | System，租户分组 | 租户和分组码索引，逻辑删除。 |
| `blade_top_menu_setting` | System，租户分组到全局菜单的关系 | 租户与分组索引、菜单索引，删除和重建关系的事务。 |
| `blade_tag_category` | System，租户标签分类 | `tenant_id, category_code` 唯一，逻辑删除不释放编码，列表索引包含排序。 |
| `blade_tag` | System，租户标签 | `tenant_id, category_id, tag_code` 唯一，树和父项索引，应用核验父节点和分类。 |
| `blade_param` | System，租户通用参数和运行时受管配置 | `tenant_id, managed_key` 对有效受管键唯一，去首尾空白、制表和换行归一化、转小写。普通参数过滤、键保留前缀和乐观版本需要联验。 |
| `blade_setting_audit` | System，租户追加审计 | `tenant_id, setting_key, after_version` 唯一，租户及创建时间索引，随配置事务提交。 |
| `blade_log_api` | System MQ 消费者，租户追加日志 | 租户和时间、操作者及追踪索引，账号快照最多 254 字符。 |
| `blade_log_error` | System MQ 消费者，租户追加日志 | 租户和时间、追踪索引，账号快照最多 254 字符。 |
| `blade_log_usual` | System 日志接口，租户追加日志 | 租户和时间、服务与等级索引，保留账号原快照。 |
| `blade_mq_outbox` | System 的 RBAC 事务通过 `pkg/mq` 写入；System 和启用 MQ 的 Commerce 都装配转发器 | 按状态和下次重试时间扫描，租户和状态辅助索引，保持消息键、租户、载荷、追踪及重试游标。Commerce 服务履约使用独立任务表。 |
| `blade_auth_client` | Auth，租户客户端业务目录 | `client_id` 全局唯一，租户索引；`state`、`revision` 和租约决定状态，保留审计历史 NULL。 |
| `blade_auth_client_operation` | Auth，租户客户端变更和恢复状态 | `tenant_id, operation_key` 唯一，保持请求摘要、状态和操作人与目录的一致性。 |
| `blade_auth_email_binding` | Auth，租户邮件确认绑定 | `tenant_id, email` 和 `tenant_id, user_id` 各自唯一；区分绑定表唯一和用户表全局有效邮箱唯一。 |
| `blade_auth_email_code` | Auth，租户短效凭证 | `key` 主键、租户与用户索引，保留摘要、过期值和尝试计数。 |
| `blade_auth_email_rate` | Auth，租户限流状态 | `key` 主键，过期与计数行为。 |
| `blade_auth_email_flow` | Auth，租户邮件流程状态 | `key` 主键和全局 `slot` 唯一，租户、用户、过期索引；行锁、凭证一次消费和 upsert。 |
| `blade_auth_email_recovery` | Auth 恢复命令，租户恢复状态 | 租户与用户索引，恢复修订号和凭证过期值。 |
| `blade_auth_browser_session` | Auth，按 `owner_tenant` 明确隔离的会话状态 | `family_id` 唯一，租户用户及绝对过期索引，会话与用户和租户安全修订共同校验。 |
| `blade_auth_session_consumed` | Auth，已消费会话凭证 | `session_id, digest` 复合主键，过期索引；租户归属随父会话校验。 |
| `blade_schema_migrations` | 部署迁移器，全库技术元数据 | 版本主键，保存 SHA-256 和 UTC 执行时间，目标库独立维护迁移历史。 |

写入和授权依据见 [System 数据模型](../../services/system/internal/model/model.go) · [System 服务](../../services/system/internal/server/systemserver.go) · [System 事件消费者](../../services/system/internal/svc/servicecontext.go) · [Auth 逻辑](../../services/auth/internal/logic) · [客户端目录](../../services/auth/internal/server/clients.go) · [登录会话](../../services/auth/internal/logic/session.go) · [发件箱](../../pkg/mq/outbox.go) · [Commerce 转发器](../../services/commerce/internal/svc/servicecontext.go)。

### Desk、Resource 与 AI

| 表 | 写入归属及范围 | 迁移时核对的约束与索引 |
| --- | --- | --- |
| `blade_notice` | Desk，租户通知 | 租户和类别、创建部门、逻辑删除索引。 |
| `blade_report` | Desk，租户报表目录 | `tenant_id, creation_key` 唯一，`state`、租约、操作键和修订号支撑同步与 CAS；历史内容及审计字段允许 NULL。 |
| `blade_report_design_session` | Desk，租户短效设计会话 | `digest` 主键，租户和过期索引，校验用户、令牌和报表修订号。 |
| `blade_attach` | Resource，租户附件 | 租户及名称、存储配置、用途和删除状态查询；Commerce 私有用途要求版本、SHA-256。System 的附件模型是报表等场景用的读取投影。 |
| `blade_oss` | Resource，租户存储配置 | 租户与配置编码、软删除索引；默认配置切换使用事务和行锁。 |
| `blade_ai_prompt` | AI，租户提示词草稿 | `tenant_id, prompt_code` 唯一，按创建人、类型、更新和逻辑删除过滤。 |
| `blade_ai_prompt_version` | AI，租户不可变发布版本 | `tenant_id, prompt_id, version_no` 唯一，发布时间索引，JSON 序列化的快照原值随版本保留。 |

写入和只读投影依据见 [Desk 通知](../../services/desk/internal/server/deskserver.go) · [Desk 报表](../../services/desk/internal/report/server.go) · [Resource 服务](../../services/resource/internal/server) · [System 附件统计](../../services/system/internal/server/batch4a.go#L197) · [AI 服务](../../services/ai/internal/server/aiserver.go)。

### Commerce

全部由 Commerce 写入、按租户分区访问。绝大多数子表通过 `tenant_id, id` 复合外键约束同租户关系。订单、订单项、账本和权益是需要保留的交易事实。CHECK 涉及状态、有效区间、字段组合和幂等记录类型。 [持久化模型](../../services/commerce/internal/model) · [主迁移](../../deploy/sql/migrations/000020_commerce_points_schema.up.sql) · [服务履约迁移](../../deploy/sql/migrations/000033_commerce_service_fulfillment.up.sql)

| 表 | 用途 | 迁移时核对的约束与索引 |
| --- | --- | --- |
| `blade_commerce_category` | 分类目录 | 租户复合自引用外键，分类树、启停及软删除索引。 |
| `blade_commerce_product` | 商品目录 | 租户商品码永久唯一，租户分类复合外键，商城列表索引。 |
| `blade_commerce_sku` | SKU 目录 | 租户 SKU 码永久唯一，租户商品复合外键，版本和价格约束。 |
| `blade_commerce_product_asset` | SKU 附件版本 | 租户、SKU、版本唯一，与 SKU 复合外键，Resource 引用通过 RPC 验证。 |
| `blade_commerce_card_batch` | 卡密导入批次 | 租户 SKU 复合外键、批次数量检查、SKU 与创建时刻索引。 |
| `blade_commerce_card` | 库存及出售状态 | 租户、SKU、卡密摘要唯一，SKU、批次、订单项复合外键，按 SKU 和可用状态选取库存。 |
| `blade_commerce_asset_account` | 积分账户 | 租户、归属人、资产类型唯一，非负余额、部门可见性与账户修订。 |
| `blade_commerce_asset_entry` | 追加账本 | 租户、账户及修订唯一，来源与冲正各自唯一，账户及冲正记录复合外键。 |
| `blade_commerce_order` | 已成交订单 | 订单号全局唯一，按租户和购买人或部门列举订单。 |
| `blade_commerce_order_item` | 成交快照 | 每租户订单一条，订单、商品、SKU 和附件复合外键，交付类型约束必填字段。 |
| `blade_commerce_settlement` | 结算事实 | 租户内订单与账本条目分别唯一，复合外键。 |
| `blade_commerce_entitlement` | 下载权益 | 租户内订单项唯一，订单项和附件复合外键，购买人索引。 |
| `blade_commerce_delivery` | 交付事实 | 租户内订单项、单元号唯一，卡密及权益各自唯一，保留 NULL 与复合外键语义。 |
| `blade_commerce_service_binding` | SKU 的外部服务绑定 | `tenant_id, sku_id` 复合主键与外键，提供方和权益版本通过业务契约关联。 |
| `blade_commerce_fulfillment_task` | 服务履约技术状态 | 租户内订单唯一，订单复合外键与下次执行索引，重启后保留租约、失败和外部结果。 |
| `blade_commerce_request` | 请求幂等凭据 | 租户、操作者、操作及请求 ID 唯一，保留请求摘要和已提交结果。 |

### VPN

| 表 | 写入归属及范围 | 迁移时核对的约束与索引 |
| --- | --- | --- |
| `blade_vpn_panel` | VPN，全局面板和连接配置 | `panel_key` 唯一、状态检查、未删除分页，保留加密凭据。 |
| `blade_vpn_plan` | VPN，租户套餐 | 租户套餐码和租户复合 ID 唯一，按租户、删除状态查询。 |
| `blade_vpn_plan_version` | VPN，租户发布版本快照 | 租户、套餐、版本号唯一。`000041` 添加可空节点范围快照 `inbound_scope`。 |
| `blade_vpn_panel_plan` | VPN，租户套餐与全局面板的关系 | `(panel_id, tenant_id, plan_id)` 主键，面板和租户套餐外键，候选索引按租户、套餐、状态。 |
| `blade_vpn_panel_inbound` | VPN，平台面板入站目录 | `000040` 新增，雪花主键和 `(panel_id, protocol, tag)` 唯一索引。标签使用 `C` 排序规则，缺失记录保留原身份。 |
| `blade_vpn_account` | VPN，租户账号绑定 | `(panel_key, username)` 全局唯一，面板键区分大小写、用户名不区分，租户与面板、用户及部门索引。 |
| `blade_vpn_account_operation` | VPN，租户远端操作状态 | 租户、操作者和请求 ID 唯一；生成列 `active_account_id` 占用唯一；面板及活跃操作查询。 |
| `blade_vpn_subscription` | VPN，租户订阅与持久开通任务 | 租户、来源、创建人、请求 ID 唯一。`holds_slot = 1 AND is_deleted = 0` 时按租户和拥有者唯一。`000041` 添加可空受理标签快照 `inbound_tags`。 |

### VPN 入站核对与存量迁移

- `000042` 为面板增加 `inbound_revision BIGINT NOT NULL DEFAULT 0` 和 `inbound_sales_managed BOOLEAN NOT NULL DEFAULT FALSE`。目录增加 `isolated_revision BIGINT NOT NULL DEFAULT 0` 和 `reappeared BOOLEAN NOT NULL DEFAULT FALSE`。目录状态分别为 `1` 待上架、`2` 已上架、`3` 发生过标签重现或配置变化且待复核。标签缺失另由 `missing` 表示。
- 账户操作增加可空 `inbound_review JSONB`，记录目录修订、原周期、版本、订单、实际标签和确认目标。沿用现有账户操作唯一及互斥索引，另为面板核对历史和已核对账户增加部分索引。订阅增加 `inbound_adopted BOOLEAN NOT NULL DEFAULT FALSE` 与可空 `inbound_order_mapping JSONB`，分别记录已生效周期接入和未下发旧订单的显式映射。
- 升级不自动推断存量节点。部署前保持新入口和订阅 Host 隔离，按顺序应用 `000040` 至 `000042`，再部署 VPN、Gateway 和 Saber。刷新目录后预览受影响版本、账户和 VPN 已受理订单。商城尚未送达 VPN 的成交单需要在商城履约队列同步核对。
- 核对失败时继续隔离入口与 Host。保留 `000042` 及持久核对结果，按相同请求标识重试待回读账户。若要回滚应用，先暂停该面板相关新成交与无节点快照的开户，确认旧版本无法重新发放隐式面板权限，再回滚服务。已成交订单、版本和账本仍按原契约处理。

### VPN 入站核对与存量迁移

- `000042` 为面板增加 `inbound_revision BIGINT NOT NULL DEFAULT 0` 和 `inbound_sales_managed BOOLEAN NOT NULL DEFAULT FALSE`。目录增加 `isolated_revision BIGINT NOT NULL DEFAULT 0` 和 `reappeared BOOLEAN NOT NULL DEFAULT FALSE`。目录状态分别为 `1` 待上架、`2` 已上架、`3` 发生过标签重现或配置变化且待复核。标签缺失另由 `missing` 表示。
- 账户操作增加可空 `inbound_review JSONB`，记录目录修订、原周期、版本、订单、实际标签和确认目标。沿用现有账户操作唯一及互斥索引，另为面板核对历史和已核对账户增加部分索引。订阅增加 `inbound_adopted BOOLEAN NOT NULL DEFAULT FALSE` 与可空 `inbound_order_mapping JSONB`，分别记录已生效周期接入和未下发旧订单的显式映射。
- 升级不自动推断存量节点。部署前保持新入口和订阅 Host 隔离，按顺序应用 `000040` 至 `000042`，再部署 VPN、Gateway 和 Saber。刷新目录后预览受影响版本、账户和 VPN 已受理订单。商城尚未送达 VPN 的成交单需要在商城履约队列同步核对。
- 核对失败时继续隔离入口与 Host。保留 `000042` 及持久核对结果，按相同请求标识重试待回读账户。若要回滚应用，先暂停该面板相关新成交与无节点快照的开户，确认旧版本无法重新发放隐式面板权限，再回滚服务。已成交订单、版本和账本仍按原契约处理。

写入和租户谓词见 [VPN 服务](../../services/vpn/internal/server) · [订阅迁移](../../deploy/sql/migrations/000034_vpn_subscriptions.up.sql)。

## 运行时方言、事务及测试入口

| 范围 | 已查到的行为与依赖 | 回归入口 |
| --- | --- | --- |
| 底座与迁移 | 数据库入口调用 MySQL Dialector。连接配置和凭据覆盖以 `MYSQL_*` 为主。部署迁移使用 `DATABASE()`、`GET_LOCK()` 和 `information_schema` 目录，记录历史版本与校验和。租户和 DataScope 依赖模型适用的回调，`Raw`、无模型 `Table` 和手写关联必须显式验证每个谓词。 | [连接与插件测试](../../pkg/database) · [迁移器测试](../../pkg/migration) · [MySQL 结构漂移与历史缺口](../../services/commerce/internal/schema/schema_integration_test.go) · [Gateway 集成建库](../../services/gateway/test/runtime_integration_test.go) |
| Auth | 注册使用原生 `SELECT EXISTS` 查全局有效邮箱；邮件凭证包含反引号 `key`、指定 `slot` 的 `OnConflict`、行锁及事务。浏览器会话按租户、用户、会话的行锁顺序校验，客户端目录使用操作幂等、租约和跨 Hydra 的可恢复事务。 [注册](../../services/auth/internal/logic/registration_email.go) · [邮件流程](../../services/auth/internal/logic/email_flow.go) · [改密](../../services/auth/internal/logic/password_reset.go) · [会话](../../services/auth/internal/logic/session.go) | [邮箱 MySQL](../../services/gateway/test/email_identity_mysql_test.go) · [密码重置 MySQL/Redis](../../services/gateway/test/password_reset_mysql_test.go) · [浏览器会话 MySQL/Redis](../../services/gateway/test/browser_session_test.go) · [客户端及报表字段迁移](../../services/gateway/test/database_fields_mysql_test.go) |
| System | 受管参数在 MySQL 使用 `BINARY` 比较与生成列，用事务、版本和审计约束更新；部分更新行锁分支只在 MySQL 启用。权限及报表通过显式 DataScope。标签树写入含行锁。 [参数入口](../../services/system/internal/server/param_guard.go) · [事务存储](../../services/system/internal/server/settings_store.go) · [标签](../../services/system/internal/server/tag.go) · [报表取数](../../services/system/internal/server/report.go) | [受管参数 MySQL](../../services/system/internal/server/settings_storage_mysql_test.go) · [Redis 双副本](../../services/system/internal/server/settings_redis_mysql_test.go) · [授权与 DataScope](../../services/system/internal/server/authorization_test.go) · [报表取数测试](../../services/system/internal/server/report_test.go) |
| Commerce | `READ COMMITTED` 整事务，MySQL 1213/1205 重试和 1062 唯一冲突分类。显式 `Table`/`Raw` 拼租户与作用域，部分引用锁仅 MySQL 路径添加 `FOR UPDATE`。重点测试行锁、失败回滚、成功幂等、外部结果回查和卡密原文可解密。 [事务入口](../../services/commerce/internal/domain/session.go) · [引用过滤和锁](../../services/commerce/internal/persistence/references.go) | [交易集成测试](../../services/commerce/internal/server/commerce_integration_test.go) · [交易并发与履约](../../services/commerce/internal/server) · [持久化集成](../../services/commerce/internal/persistence/store_integration_test.go) · [Gateway MySQL](../../services/gateway/test/commerce_mysql_test.go) |
| VPN | 面板绑定 `INSERT … SELECT` 使用 `UTC_TIMESTAMP(3)` 及 `ON DUPLICATE KEY UPDATE` 保留原记录。部分订阅及履约查询用 `BINARY` 强制租户一致，含无模型多表条件和行锁；面板配置有 `REPEATABLE READ` 只读事务。 [面板与套餐绑定](../../services/vpn/internal/server/panel_plans.go) · [订阅](../../services/vpn/internal/server/subscriptions.go) · [履约](../../services/vpn/internal/server/fulfillment.go) · [原生账号查询](../../services/vpn/internal/server/claimable_accounts.go) | [VPN MySQL 测试](../../services/vpn/internal/server) · [Gateway VPN 菜单 MySQL](../../services/gateway/test/vpn_menu_mysql_test.go) |
| Desk、Resource、AI | 报表目录 `RowsAffected` 驱动租约 CAS；Resource 用带租户和删除条件的行锁保持默认配置、上传关联和私有下载元数据一致；AI 用行锁和草稿修订号保护发布、快照和回滚。 [Desk 报表事务语义](../../services/desk/internal/report/server.go) · [存储配置](../../services/resource/internal/server/storage_management.go) · [AI 发布](../../services/ai/internal/server/aiserver.go) | [通知](../../services/desk/test/desk_test.go) · [报表服务](../../services/desk/internal/report/server_test.go) · [资源](../../services/resource/test/resource_test.go) · [AI](../../services/ai/test/ai_test.go) |
| Outbox、日志 | `ExecuteInTx` 事务写入，分布式锁保护到期扫描，发布后更新状态，失败在重启后保留租户及重试信息。System 消费 Gateway 事件并持久化日志。 [Outbox](../../pkg/mq/outbox.go) · [System 消费者](../../services/system/internal/svc/servicecontext.go) | [提交与回滚](../../pkg/mq/mq_test.go) · [重启恢复](../../pkg/mq/outbox_recovery_test.go) · [真实数据库集成编排](../../scripts/integration.go) |

## MySQL 迁移归类

结构变更以累计执行结果确定 PostgreSQL 初始 DDL。数据修复记录原条件及处置结果，作为存量预检及转换依据。种子从实际依赖的目录、授权和参考数据定义，演示租户及账号按环境单独载入。保留 MySQL 原脚本和 SHA-256。 [迁移目录](../../deploy/sql/migrations) · [预检脚本](../../deploy/sql/precheck) · [基础字段实施记录](base-fields-completion.md)

| 版本 | 类别与影响 |
| --- | --- |
| `000001`–`000004` | 结构。基础权限、通知和 Outbox；异常日志；附件和对象存储；岗位及区划。 |
| `000005`–`000008` | 种子。RBAC 读取权限、参数导航、岗位菜单及字典、核心导航与区划字典。 |
| `000009`–`000010` | 结构和种子。业务日志、顶部菜单及注册参数；标签、AI 提示词及发布版本。 |
| `000011` | 结构、数据修复、种子。资源管理索引和字段、既有对象存储数据、菜单动作。 |
| `000012` | 结构。用户岗位关联字段。 |
| `000013`–`000014` | 结构和种子。Auth 客户端及操作、邮件验证码和绑定；Desk 报表目录和设计会话。 |
| `000015`–`000016` | 结构。密码邮件流程及恢复；浏览器会话、一次性使用记录及安全修订。 |
| `000017` | 结构。增加有效账户与有效邮箱生成列和唯一性。 |
| `000018`–`000019` | 结构。客户端、报表基础字段，保留对应历史 NULL 和生命周期。 |
| `000020`–`000021` | 结构。Commerce 基础交易表，附件增加 Commerce 私有用途和完整性。 |
| `000022`–`000024` | 种子。Commerce 管理、自助权限，VPN 面板菜单。 |
| `000025`–`000029` | 结构和种子。VPN 账号、操作、套餐和版本、面板、面板套餐绑定。 |
| `000030`–`000031` | 结构。VPN 账号操作增加面板字段和索引；扩展登录账号长度、有效邮箱改为全局唯一。 |
| `000032` | 数据修复和结构。按有效且无冲突条件同步已验证邮箱，递增被更新账号的安全修订号；日志账号列扩宽。 |
| `000033` | 结构。Commerce 服务商品、绑定、履约状态和成交约束。 |
| `000034` | 结构和种子。VPN 订阅表、关联版本字段和运营权限。 |
| `000035` | 结构。受管配置键和变更审计；上线前单独核对历史前缀及归一化冲突。 |
| `000036`–`000039` | 种子。VPN、Commerce 设置入口，商城图标及 VPN 分组导航。 |
| `000040`–`000042` | VPN 面板入站目录、版本和订阅节点快照、受控上架、账户核对及存量订单映射。 |
| `000043` | 统一消息 Wave 1：`blade_desk_inbox_sync_seq` 序列、`blade_desk_inbox.sync_seq` 与部分索引 `ix_desk_inbox_sync`、用户通知水位线表 `blade_notif_user_state`、公告读扩散已读明细表 `blade_notice_read`（0 外键/CHECK/触发器/生成列）。 |
| `000044` | 统一消息 Wave 2：扩展 `blade_desk_inbox`（`event_code`/`priority`/`group_key`/`metadata_json`）与 `blade_desk_notification_preference`（`email_digest_mode`）；新建 `blade_notif_event_record`、`blade_notif_template`、`blade_notif_delivery` 及部分唯一/清理索引（0 外键/CHECK/触发器/生成列）。 |
| `000045` | 统一消息 Wave 3：新建 `blade_notif_webhook_channel`（AES-256-GCM 密文存储 + `uq_notif_webhook_name` 部分唯一索引）与消息中心菜单/按钮种子（ID `1123598815738681540`–`1123598815738681547`，仅授予默认管理员角色；0 外键/CHECK/触发器/生成列）。 |
| `000046` | 统一消息 Wave 3：新建 `blade_notif_digest_bucket`（邮件与 Webhook 摘要聚合桶，`uq_notif_digest_collecting` 部分唯一索引与 `ix_notif_digest_due` 扫描索引；0 外键/CHECK/触发器/生成列）。 |

## 环境与迁移路线

| 环境或入口 | 仓库声明 | 路线与待确认信息 |
| --- | --- | --- |
| 本地最小部署 | MySQL `8.0.43`，快照与种子，持久命名卷；最小模式可关闭附加组件。 [最小编排](../../deploy/docker-compose/minimal.yml) | 隔离新环境空库建库；已有命名卷若有需保留数据，按存量导入。现有数据状态由环境所有者确认。 |
| 本地全栈联调 | MySQL `8.0.33`，显式旧认证插件与 `utf8mb4_general_ci`，容器时区 `Asia/Shanghai`；编排还包含 Redis、Nacos、Kafka、MinIO 和可观测性组件。 [全栈编排](../../deploy/docker-compose/docker-compose.yml) | 隔离新环境空库建库；用现有测试数据导入补充兼容和扩展依赖验证。 |
| 集成测试及 CI | MySQL `8.0.43` 临时库，编排先执行迁移，再运行真实数据库用例；Redis 和 MinIO 按方案启用。 [测试编排](../../deploy/docker-compose/testing.yml) · [集成入口](../../scripts/integration.go) · [CI 工作流](../../.github/workflows/ci.yml) | PostgreSQL 独立临时库验证空库、重复迁移、真实并发和合成数据导入；MySQL 保留回归。 |
| Kubernetes、Nacos 与有存量的联调环境 | K8s 先执行迁移 Job 再启动服务；业务 DSN 及凭据由环境配置。Nacos 零密钥模板是示例。 [部署脚本](../../deploy/k8s/apply.ps1) · [迁移 Job](../../deploy/k8s/03-migration-job.yaml) · [Nacos 基础模板](../../deploy/nacos/base) · [dev 覆盖](../../deploy/nacos/overlays/dev) | 目标平台和版本、源 MySQL 实际补丁版本和历史迁移起点、数据规模、增长、连接及峰值、可用备份和恢复记录由环境所有者确认。存量环境先演练停写导入；超预算再评估追平机制。 |
| 可选 Hydra | 独立 PostgreSQL 16 容器及 Hydra 自己的 `migrate sql` 命令。 [Hydra 编排](../../deploy/docker-compose/docker-compose.hydra.yaml) | 延续独立库和角色，运行验证涵盖 Auth 客户端目录与外部操作。 |

开发和 CI 沿用规格的 PostgreSQL 18 主版本，部署时固定已验证的小版本或镜像摘要。官方在 2026-11-25 列出 `18.7` 为当前 18 系列小版本，支持至 2030-11-14。隔离 Docker `linux/amd64` 实测使用本机已有的 `postgres:18-alpine`（实际为 `18.3`），目录确认 `UTF8`、内建 `C.UTF-8`、`UTC` 和网络 `scram-sha-256`，镜像未提供 `vector` 扩展。部署连接使用验证证书及主机名的 TLS。 [PostgreSQL 支持周期](https://www.postgresql.org/support/versioning/) · [建库参数](https://www.postgresql.org/docs/18/app-initdb.html) · [密码认证](https://www.postgresql.org/docs/18/auth-password.html) · [TLS](https://www.postgresql.org/docs/18/libpq-ssl.html)

数据库默认排序用于隔离启动基线。工单 03 仍需逐字段验证源规则下的大小写、重音、尾随空格及唯一性，并按源会话时区确定历史 `DATETIME` 的墙上时间或绝对时刻。正式平台的小版本、证书策略及 `pgvector` 可用性由环境所有者确认。 [排序规则](https://www.postgresql.org/docs/18/collation.html) · [日期时间](https://www.postgresql.org/docs/18/datatype-datetime.html) · [pgvector](https://github.com/pgvector/pgvector)

| 待环境所有者确认 | 查证口径 | 影响 |
| --- | --- | --- |
| 实际源库版本、迁移记录、数据库及关键业务列字符集、排序规则、会话时区、认证 | 只读读取版本和聚合目录，核对 `blade_schema_migrations` 最高版本及校验和，联查部署变更记录。 | 工单 03、04、09、10 |
| 数据保留范围、各表行数和体量、增长、平均及峰值连接、恢复可用的备份 | 用经授权的汇总数据、监控面板及备份恢复报告，记录时间段和统计方法。 | 工单 09、10、11 |
| 目标平台及支持的 PostgreSQL 小版本、扩展、区域、TLS 证书和时区策略 | 平台支持矩阵与隔离实例实测，运行和迁移角色分别验证授权；记录 `pg_available_extensions` 的 `vector` 可用性。 | 工单 02、03、09、11 |
| 停写预算、RPO、RTO、回退责任和运行性能阈值 | 环境所有者、数据库负责人及业务发布负责人联合确认。用相同压测流量、样本体量、连接池和资源规格比较登录、目录、兑换、订阅的吞吐及 p95/p99 延迟，加上错误率、CPU、内存、连接和锁等待。 | 工单 10、11、12 |

## 共享连接配置

`database.InitGorm` 默认使用 MySQL。选择 PostgreSQL 时设置 `DB.Driver` 为 `postgres`，并提供 `DB.DSN` 或部署 Secret `BLADE_DB_DSN`。严格 Nacos 模式先合并共享配置和服务配置，再注入 Secret。本地模式读取 YAML 后应用环境覆盖。原 `MYSQL_*` 覆盖继续服务于 MySQL。部署 PostgreSQL DSN 使用 `sslmode=verify-full` 与可信 CA，并设置 `TimeZone=UTC`，隔离本地联调可显式使用 `sslmode=disable`。 [数据库初始化](../../pkg/database/database.go) · [配置加载](../../pkg/config/service.go) · [TLS](https://www.postgresql.org/docs/18/libpq-ssl.html)

`database.ClassifyError` 按驱动错误码区分唯一键冲突、死锁、序列化失败和未获得锁。后续业务工单按各自事务边界决定重试和业务错误映射。全库部署迁移已收敛至 [scripts/cmd/migrate](../../scripts/cmd/migrate/main.go)，后台 River 运行时则通过 [database.OpenPGXPool](../../pkg/database/pgxpool.go) 创建独立有界 `*pgxpool.Pool`（默认 `MaxConns=8`、`MinConns=1`），与业务在线 GORM 连接池物理隔离。 [错误分类](../../pkg/database/errors.go) · [部署迁移命令](../../scripts/cmd/migrate/main.go) · [独立 PGX 连接池](../../pkg/database/pgxpool.go)

## 后台清理索引迁移（000025）、River 多 Schema 拓扑与 riverui 运维指南

### 1. `000025` 后台清理与发件箱巡检索引迁移

接续 `000024`，全库 PostgreSQL 版本化增量迁移当前演进至 [000025_background_cleanup_indexes.up.sql](../../deploy/sql/postgresql/migrations/000025_background_cleanup_indexes.up.sql)。本版本仅增补 4 条幂等 `CREATE INDEX IF NOT EXISTS` 语句，严格遵守 `AGENTS.md §3.5.5` 红线（0 外键、0 业务 `CHECK`、0 触发器、0 生成列），且不触碰任何 `blade_commerce_*` 表结构（保持 `services/commerce/internal/schema/postgres_manifest.json` 校验和不变）：

| 索引名 | 目标表与列定义 | 条件谓词 | 业务用途 |
| --- | --- | --- | --- |
| `idx_outbox_sent_updated` | `blade_mq_outbox (updated_at, id)` | `WHERE status = 1` | 支撑 `pkg/mq.OutboxCleaner` 有界小批量清理超过保留期（默认 7 天）的已投递记录；绝不扫描或删除 `status = 0`（待投递）与 `status = 2`（失败死信）。 |
| `idx_log_api_created_id` | `blade_log_api (created_at, id)` | 无 | 支撑 `system_log_retention_cleanup` 按需分批清理操作审计日志。 |
| `idx_log_error_created_id` | `blade_log_error (created_at, id)` | 无 | 支撑 `system_log_retention_cleanup` 按需分批清理系统异常日志。 |
| `idx_mail_delivery_log_created_id` | `blade_mail_delivery_log (create_time, id)` | 无 | 支撑 `system_log_retention_cleanup` 按需分批清理邮件投递日志（执行前经 `Migrator().HasTable` 防御检查）。 |

### 2. 部署期迁移与 4 个独立 River Schema 拓扑

- **统一部署迁移入口**：[scripts/cmd/migrate](../../scripts/cmd/migrate/main.go) 通过环境变量 `BLADE_MIGRATION_DSN` 连接目标库，先执行 `000001`–`000025` 并通过 [migrateverify](../../scripts/internal/migrateverify/verify.go) 与 [VerifyPostgreSQLArchitectureRedlines](../../services/commerce/internal/schema/postgres.go) 校验迁移校验和及 `public` Schema 架构红线，再默认调用 `ApplyAndVerifyRiverSchemas` 幂等创建并升级全部 4 个独立 River Schema（`-skip-river` 仅用于隔离测试，仍保留 `public` 红线校验）。业务微服务启动与请求处理期间严禁执行任何 DDL。
- **按服务隔离 Schema 与红线保护**：[ValidateRiverSchema](../../pkg/job/river_migrate.go) 显式拒绝空串、`public`、`information_schema` 与 `pg_*` 前缀，确保 River 内部表（`river_job`、`river_leader`、`river_queue` 等）全部隔离在专属 `river_<service>` Schema 中，既避免不同微服务共用单一 `river_leader` 导致跨服务选主饥饿，又保证 `public` Schema 零外键/零 `CHECK`/零触发器/零生成列。River 自身作业默认留存清理策略为：已完成 24h、已取消 24h、已丢弃 7d（见 [pkg/job/river.go](../../pkg/job/river.go)）。

| 服务 | 独立 River Schema | 托管周期 Worker（River `PeriodicJobs`） | 默认开关与核心策略 | 原地加固高频队列（`job.RunLoop` + PG `FOR UPDATE SKIP LOCKED`） |
| --- | --- | --- | --- | --- |
| `auth` | `river_auth` | `auth_browser_session_cleanup`、`auth_email_flow_cleanup` | 均默认开启（1h，缓冲宽限期 1h，单批 `500 × 20`）；`auth_email_flow_cleanup` 仅清理 `blade_auth_email_flow`，**严禁触碰**不可变审计表 `blade_auth_email_recovery`。 | 进程内邮箱发信队列（严禁将明文验证码落盘） |
| `commerce` | `river_commerce` | `commerce_user_account_sync`、`commerce_payment_reconcile`、`commerce_refund_notify_compensate`、`commerce_outbox_cleanup` | 前三项默认开启（60s / 1h 超时 12m / 2m）；`commerce_outbox_cleanup` 默认关闭（避免与 `system` 同库重复扫描，独立库可显式开启）。 | `commerce_recharge_credit`、`commerce_recharge_payment`、`commerce_recharge_refund`（保留 Epay V1 At-Most-Once 屏障）、`commerce_service_fulfillment`（滞留渐进退避 `5s→15s→1m→5m→15m`）、`OutboxRelayRunner` |
| `system` | `river_system` | `system_outbox_cleanup`、`system_log_retention_cleanup` | `system_outbox_cleanup` 默认开启（1h，保留 7d，死信/超龄积压上报 `blade_job_backlog_items`）；`system_log_retention_cleanup` **严格默认关闭（`Enabled: false`）**，合规确认后按需开启（默认 Cron `0 30 3 * * *`，API/邮件日志 30 天、异常日志 90 天，`<=0` 跳过对应表）。 | `OutboxRelayRunner` |
| `desk` | `river_desk` | `desk_outbox_cleanup` | 默认关闭（同库部署由 `system` 统一扫描，独立库部署可显式开启）。 | `OutboxRelayRunner` |
| `vpn` | 无需 | 无周期清理任务 | 无 River Schema 依赖。 | `vpn_subscription_worker`（到期订阅与流量周期双队列原子认领，外部面板调用锁外执行且错误日志脱敏） |

### 3. `riverui` 内网运维面板对接指引与安全边界

如需可视化巡检各微服务的 River 周期作业、运行态、失败重试或丢弃列表，可在内网运维域独立部署官方 [`riverqueue/riverui`](https://github.com/riverqueue/riverui)（`riverui` 不负责 DDL 迁移，部署前须已完成 `scripts/cmd/migrate`）：

1. **按 Schema 显式指定目标域**：由于 `go-blade` 不在 `public` Schema 建 River 表，启动 `riverui` 时**必须显式设置** `RIVER_SCHEMA`（或 CLI 参数 `-schema`）为 `river_auth`、`river_commerce`、`river_system`、`river_desk` 之一，严禁留空回退至 `public`。
2. **多 Schema 接入方式**：
   - **内网常驻分路径挂载（推荐）**：为需要观测的服务分别部署轻量 `riverui` 实例，设置各自 `RIVER_SCHEMA=river_<service>` 与 `PATH_PREFIX=/river/<service>`，统一经内网运维反向代理暴露。
   - **堡垒机按需巡检示例**（绑定 `127.0.0.1` 避免监听对外网卡，凭据须来自受管 Secret，生产启用 `sslmode=verify-full`）：

```bash
docker run --rm -p 127.0.0.1:8080:8080 \
  -e DATABASE_URL="postgres://<riverui_ro_user>:<secret>@<pg-internal-host>:5432/<dbname>?sslmode=verify-full" \
  -e RIVER_SCHEMA="river_commerce" \
  -e PATH_PREFIX="/river/commerce" \
  ghcr.io/riverqueue/riverui:latest
```

3. **硬性安全边界（严禁突破）**：
   - **严禁暴露至公网，严禁挂载至对外业务 `Gateway`**：`riverui` 不内置 go-blade 多租户与 RBAC 鉴权，必须仅部署于私网 / VPN / 堡垒机隔离网络，并由内网反向代理前置运维身份认证（OIDC / SSO / mTLS）与访问审计日志。
   - **最小权限专用数据库角色**：为 `riverui` 分配专用 PostgreSQL 角色，**严禁授予 `public` 业务表的任何读写权限**；常规巡检仅授予目标 `river_*` Schema 的 `USAGE` 与 `SELECT` 只读权限，仅在经审批需手工重试/取消作业的运维通道中按最小范围授予对应 `river_*` Schema 的必要写权限。
   - **零敏感载荷纪律**：结合 [RiverErrorHandler](../../pkg/job/river_observability.go) 严禁输出 `EncodedArgs` 与业务作业参数禁止携带明文密码、Token、验证码或支付/面板密钥的约束，防止敏感凭据在运维面板或日志中暴露。

[River 运行时](../../pkg/job/river.go) · [River Schema 迁移](../../pkg/job/river_migrate.go) · [高频状态机 RunLoop](../../pkg/job/loop.go) · [发件箱清理器](../../pkg/mq/outbox_cleanup.go)
