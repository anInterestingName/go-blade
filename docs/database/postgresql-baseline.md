# PostgreSQL 18 业务库基线

基线以 MySQL 8.0.43 从空库执行 `000001`～`000039` 的结果为版本依据，并核对 `01_schema.sql` 与 `02_seed_data.sql` 的实际执行结果。目标端独立保留结构与种子版本。完整的列、默认值、可空性、索引、外键和 CHECK 见逐表 DDL。源端 39 个脚本的 SHA-256 与 MySQL 迁移记录逐条对应，供导入预检记录来源。Git 保留版本化迁移脚本的原始字节与换行。 [MySQL 对照盘点](postgresql-migration-inventory.md) · [结构](../../deploy/sql/postgresql/migrations/000001_base_schema.up.sql) · [种子](../../deploy/sql/postgresql/migrations/000002_reference_seed.up.sql) · [源校验和](../../deploy/sql/postgresql/mysql-000001-000039.sha256)

## 与两套 MySQL 建库路径的取舍

| 范围 | PostgreSQL 基线 |
| --- | --- |
| 业务与技术表 | 创建全部 58 张表，包含只在增量路径创建的 `blade_auth_client_operation`、`blade_report_design_session`。部署迁移历史由 PostgreSQL 迁移器维护，导入阶段不复制 MySQL 历史表。 |
| 租户与对象存储 | 同时保留快照 `blade_tenant.tenant_id` 唯一键和增量 `blade_oss.active_tenant` 可空列及唯一键。`active_tenant` 继续由 Resource 的启用、停用及删除路径维护。导入前核查历史重复租户及存在多个启用配置的租户。 |
| 用户岗位字段 | `blade_user.post_id` 保留快照允许的历史 NULL，新建记录的默认值为 `''`。增量路径已有的非空原值按原值导入。 |
| 审计自动更新时间 | 对快照中的 16 个自动更新字段保留秒级行为。实际行内容变化且未提供不同时间值时，数据库写入当前 UTC 时间。显式提供的不同时间保留，空操作保持原时间。生成列在 PostgreSQL 的 BEFORE 触发器之后计算，变化检测只比较输入列。 |
| 目录历史 | Auth 客户端和报表目录的审计人员沿用源默认 0，未知历史创建和修改时间保留 NULL。沿用原 `state`、`revision` 和租约字段。 [基础字段实施记录](base-fields-completion.md) |
| 导入时填充 | 原业务主键、租户、版本和操作主体按源值写入。账号和邮箱规范键、受管参数规范键、VPN 占位及未完成账户动作等生成列从导入行派生。`blade_oss.active_tenant` 是应用写列，存量快照缺列时按状态及删除规则核对后填充。 |

## 字段、比较和约束

| 源语义 | 目标写入与验收 |
| --- | --- |
| 字符、大小写及重音 | `VARCHAR(n)` 保留字符长度。`utf8mb4_general_ci`、`utf8mb4_0900_ai_ci` 和 `ascii_general_ci` 映射为 ICU 一级强度的 `blade_ci_ai`，覆盖常用大小写和重音匹配。`utf8mb4_bin` 与 `ascii_bin` 映射为 `COLLATE "C"`。ASCII 列通过字节数与字符数相同校验值域。隔离库用内建 `C.UTF-8` 作为数据库默认排序，各字符串列使用自身显式规则。 [PostgreSQL 排序规则](https://www.postgresql.org/docs/18/collation.html) |
| 唯一键及尾随空格 | 对从 `PAD SPACE` 的普通 VARCHAR 迁移且参与业务唯一键的列保留 `rtrim` 表达式唯一性。原列约束支持指定冲突键及复合外键。账号、邮件、受管参数这些生成值自身包含规范化。一般查询和复合外键在 PostgreSQL 按各列显式规则核对原值，历史首尾空格及 MySQL 与 ICU 的特殊 Unicode 等价差异列入导入预检。 [MySQL PAD SPACE 语义](https://dev.mysql.com/doc/refman/8.0/en/charset-binary-collations.html) · [PostgreSQL 表达式索引](https://www.postgresql.org/docs/18/indexes-expressional.html) |
| 账号、邮件和受管配置 | 有效账户的租户内唯一和有效邮箱全局唯一使用保留的生成列。空邮箱与已删除记录允许 NULL。受管参数键先替换制表、回车、换行，去首尾空格及转小写，按租户保护 `settings.` 下有效键。普通参数依原业务规则。 [MySQL 账号和邮箱](../../deploy/sql/migrations/000031_email_account_identity.up.sql) · [MySQL 受管配置](../../deploy/sql/migrations/000035_managed_param_storage.up.sql) |
| VPN 与 Commerce | VPN 有效占位唯一范围是二进制租户 ID 与拥有者，删除和释放占位后可复用。商城业务键保留大小写区分及永久占用约束。复合 FK 保留 `(tenant_id, id)` 及各源端引用列，跨租户引用被拒绝。 |
| 日期时间 | `DATETIME` → `timestamp(0) without time zone`，`DATETIME(3)` → `timestamp(3) without time zone`。保留源端存下的墙上时间和精度。商城账务与履约时间、VPN 毫秒调度值沿用源 UTC 约定。旧管理、审计等字段按源写入时区核对，导入时按字段判定日历值或时刻，历史 NULL 原样保留。UNIX 秒和毫秒字段保留整数及各自单位。 [PostgreSQL 时间类型](https://www.postgresql.org/docs/18/datatype-datetime.html) |
| 整数与布尔 | 有符号 `BIGINT`、`INT`、`SMALLINT` 分别对应 `bigint`、`integer`、`smallint`。数值 `TINYINT` 使用 `smallint` 加原范围检查。浏览器会话 `remembered` 和 VPN 操作 `desired_enabled` 对应 Go 布尔值，历史值预检为 0、1 或源端允许的 NULL。 |
| 密文和 JSON | 二进制密文使用 `bytea`，保留字节并检查源端最大长度。Commerce 两个 `display_json` 保留 `json` 类型及对象、数组语义，业务继续反序列化为 Go 结构；对账按值比较。AI 模板、Outbox 和客户端目录等原文本载荷仍为 `text`。 |

## 初始化与验收入口

版本 `000002` 提供根租户、角色、菜单、授权、字典、区划和公共参数。菜单合并快照的 154 条及历史迁移独有的 16 条，资源、客户端和报表的遗漏授权沿用历史迁移对种子管理员的精确授权。VPN 五个子页面沿用 `000039` 的层级和顺序。样例用户、组织树、岗位、公告和示例初始密码参数由独立的开发脚本载入。迁移存量时按主键及自然业务键与参考种子对账，保留客户实际配置。 [正式初始化](../../deploy/sql/postgresql/migrations/000002_reference_seed.up.sql) · [开发种子](../../deploy/sql/postgresql/seed/development.sql) · [VPN 菜单迁移](../../deploy/sql/migrations/000039_vpn_menu_group.up.sql)

从仓库根目录使用既有迁移命令。将迁移账号 DSN 注入 `BLADE_MIGRATION_DSN`，执行 `go run ./services/commerce/cmd/migrate`。`-dir` 可指定只读发布目录。Kubernetes 迁移 Job 从 `blade-migration` Secret 读取 DSN，镜像包含 PostgreSQL 迁移目录。应用连接设置 `TimeZone=UTC`。 [部署迁移入口](../../services/commerce/cmd/migrate/main.go) · [发布脚本](../../deploy/k8s/apply.ps1)

MySQL `000001`～`000039` 的累计结构对应 PostgreSQL `000001`，参考数据对应 `000002`。PostgreSQL 使用独立的 `blade_postgresql_schema_migrations` 记录原始脚本 SHA-256，遇到历史缺口、篡改或导入的 `blade_schema_migrations` 时拒绝部署。目标 Schema 已有表而历史为空时同样停止，需先核对建库出处。迁移和运行连接指向同一业务 Schema。迁移账号需要目标 Schema 的创建和使用权限，及对迁移对象的所有权。运行账号按职责获得业务表 DML 权限，Commerce 就绪探测读取系统目录并确认所需业务表可读。 [迁移器](../../pkg/migration/postgres.go) · [商城结构清单](../../services/commerce/internal/schema/postgres_manifest.json)

一次 PostgreSQL 部署在同一事务内获取事务级 advisory lock、检查历史、执行待应用脚本、登记版本，并核对 17 张商城表的结构。锁等待上限为 10 秒，受调用方的较短截止时间约束。脚本按原始字节交给数据库解析，保留美元引号字符串与函数体分号。脚本需要兼容事务内执行。并发执行者在锁释放后重新读取已提交历史。 [PostgreSQL advisory lock](https://www.postgresql.org/docs/18/functions-admin.html#FUNCTIONS-ADVISORY-LOCKS)

SQL、校验或连接中断导致事务失败后，从同一发布产物重跑。提交结果不明确时，重跑以库中历史及结构为准。发现历史断档或库外结构漂移时先核对数据库及原发布文件，按实际漂移恢复后再部署。保留已应用脚本的原始字节。未来 Commerce 合法 DDL 变化通过新迁移并同步更新审查过的结构清单。[PostgreSQL 发布校验](../../services/commerce/internal/schema/postgres.go)

测试入口如下。`BLADE_TEST_POSTGRES_DSN` 指向隔离的 PostgreSQL 18 实例，测试创建内建 `C.UTF-8` 的临时库，执行结束清理临时库。

```sh
go test -tags=integration ./pkg/migration -run '^TestPostgreSQLBaseline$' -count=1 -v
go test -tags=integration ./pkg/migration -run '^TestPostgreSQLRunner' -count=1 -v
go test -tags=integration ./services/commerce/internal/schema -run '^TestPostgreSQLCommerceMigrationAndReadiness$' -count=1 -v
```

Commerce 集成测试使用带测试角色创建权限的 PostgreSQL URI，并在独立库创建迁移和运行账号。开发样例可在隔离环境单独执行 `seed/development.sql`。2026-11-25 在 WSL2 的 PostgreSQL 18.7 上核对了 58 张表、170 条菜单、147 条角色菜单关联、VPN 导航顺序、关键业务唯一键和复合外键。验收还覆盖大小写与尾随空格、历史 NULL、毫秒精度、原始密文字节及 Commerce JSON 值。 [基线集成测试](../../pkg/migration/postgresql_baseline_integration_test.go) · [结构及权限测试](../../services/commerce/internal/schema/postgres_integration_test.go)

## Auth 与 System 兼容性

- Auth 通过 GORM 引用凭证的 `key` 列。限频 upsert 显式引用目标表中的计数和过期时间。PostgreSQL 按 `key` 或 `slot` 处理指定冲突，保留验证码重发、窗口重置和单次消费语义。历史口令登录在 PostgreSQL 查找时忽略账号尾随空格。 [Auth 邮件限频](../../services/auth/internal/logic/email.go) · [邮箱流程](../../services/auth/internal/logic/email_flow.go) · [PostgreSQL ON CONFLICT](https://www.postgresql.org/docs/18/sql-insert.html#SQL-ON-CONFLICT)
- System 在两个真实引擎对受管配置使用生成列 `managed_key`。PostgreSQL 对参数租户增加 `COLLATE "C"` 精确匹配，延续 MySQL 二进制租户比较。受管写入、公共参数批量删除继续用数据库行锁保护，业务配置版本和审计在同一事务提交。 [参数过滤](../../services/system/internal/server/param_guard.go) · [受管配置事务](../../services/system/internal/server/settings_store.go)
- Auth 与 System 通过驱动错误码和约束名识别账号和邮箱冲突。邮箱的全局占用查询仅返回布尔值，带绑定来源的原生 JOIN 保留租户及资料修订号条件。客户端目录继续读取可空历史审计时间。 [数据库错误识别](../../pkg/database/errors.go) · [邮箱身份查询](../../services/auth/internal/logic/registration_email.go)

以下用例使用 `BLADE_TEST_POSTGRES_DSN` 创建独立数据库并执行版本化脚本。双副本和网关重置用例分别通过 `BLADE_TEST_REDIS_ADDR` 和 `BLADE_PASSWORD_RESET_REDIS_ADDR` 使用隔离 Redis。邮件通过测试收件箱传递，客户端目录的 Hydra 管理接口使用仿真后端。 [Auth 兼容测试](../../services/auth/internal/server/postgres_integration_test.go) · [System 兼容测试](../../services/system/internal/server/postgres_integration_test.go) · [网关重置验收](../../services/gateway/test/password_reset_postgres_integration_test.go)

```sh
go test -tags=integration ./services/auth/internal/server ./services/system/internal/server ./services/gateway/test -run '^TestIntegration_(AuthPostgreSQL|SystemPostgreSQL|PasswordResetPostgreSQLRedis)$' -count=1
```

## Commerce 兼容性

- 关联写入在 PostgreSQL 与 MySQL 上都使用 `FOR UPDATE`。检查包含经营租户、适用的逻辑删除与 DataScope 条件。需要同时锁定商品与 SKU 时，先锁商品再锁 SKU。真实 PostgreSQL 验证了父商品锁等待、删除后拒绝新增 SKU 及同版本更新只有一笔成功。 [关联检查](../../services/commerce/internal/persistence/references.go) · [持久化测试](../../services/commerce/internal/persistence/postgres_integration_test.go)
- 商城事务通过统一的数据库错误分类识别死锁、序列化冲突及锁超时，并在请求时限内最多尝试三次整事务。并发开户遇到重复键时，插入的嵌套事务回滚到保存点，随后重新锁定已提交账户。重复兑换在事务回滚后按原请求键回查。分别验证了最后一张卡、最后一笔积分、同请求重放和逐步写入失败的整单回滚。 [事务和请求重放](../../services/commerce/internal/domain/session.go) · [锁超时测试](../../services/commerce/internal/domain/postgres_integration_test.go) · [业务测试](../../services/commerce/internal/server/postgres_integration_test.go)
- 历史窗口对账将数据库求和的完整十进制结果读入字符串，再以大整数核对账本及结算，覆盖窗口之外的大额扣减。卡密以原密钥重建服务后能读出原值，已成交快照和资料下载权益保留。履约验证使用仿真 gRPC 交付方，覆盖回复超时后以原履约 ID 回查和 Worker 重建后继续处理。确认未交付时保留原结算并记录稳定失败原因，积分补偿由独立工单跟进。 [账本核对](../../services/commerce/internal/reconciliation/reconciliation.go) · [履约测试](../../services/commerce/internal/server/service_fulfillment_test.go) · [积分补偿工单](../../.scratch/vpn/issues/12-fulfillment-reconciliation.md)

```sh
go test -tags=integration ./services/commerce/internal/server ./services/commerce/internal/persistence ./services/commerce/internal/domain ./services/commerce/internal/schema -run '^TestPostgreSQLCommerce' -count=1 -v
```

## 商城须知与封面发布

- `000011` 为商品增加非空的卖点 JSON 文本、须知模式与自定义正文，存量记录默认分别为 `[]`、`default`、空串。历史订单沿用原有使用指引，新增的须知快照默认为空。新订单写入全品类使用指引及成交时的生效须知。数据库继续限制兑换链接和按钮仅用于卡密商品。 [000011 迁移](../../deploy/sql/postgresql/migrations/000011_commerce_shop_ux_v2.up.sql)
- `blade_commerce_shop_policy` 是租户业务表，使用雪花主键和 UTC 毫秒审计时间。每租户只允许一条有效记录，逻辑删除后可重新创建。配置正文默认空串，编辑使用并发版本。租户未配置或保存空正文时采用系统条款。
- 先用同一发布版本的迁移工具应用 `000011`，为 Commerce 运行账号授予新表的读写权限，再更新 Resource、Commerce 和 Gateway。保护模式下同步更新 Resource RPC 方法权限。若迁移失败，使用同一迁移产物重跑。新旧 Commerce 实例分别要求各自版本的结构清单，回退前需评估是否已写入新版字段。 [RPC 策略](../../deploy/rpc/policies.json)
- 一站式私有资料托管先由 Resource 冻结附件用途，再执行 Commerce 本地事务。商城写入失败后可用同一附件重试，已冻结的附件保留原用途和资料版本。

## VPN 兼容性

- HK 历史套餐回填以 UTC 毫秒写入。PostgreSQL 按面板、租户和套餐组合跳过已存在的绑定，保留创建信息和后续启停。面板默认投影对未设默认的套餐返回 `false`。 [面板绑定与回填](../../services/vpn/internal/server/panel_plans.go)
- 新开通的版本与候选面板查询，PostgreSQL 使用 `COLLATE "C"` 匹配授权租户。订阅占位按数值 0 和 1 写入，由生成列和唯一键约束每个租户下的有效订阅。并发受理通过数据库错误分类重试整事务。若等待期间同一运营请求已被受理，回滚后按原请求键回放。 [订阅受理](../../services/vpn/internal/server/subscriptions.go) · [履约目录](../../services/vpn/internal/server/fulfillment.go)
- 真实 PostgreSQL 18.7 验证面板凭据加密、轮换和跨副本读取，覆盖同键并行发放、跨面板争抢、两租户占位、请求键大小写、面板拒绝和订阅到期释放。通过真实 gRPC 与仿真 TLS 面板验证套餐发布快照、实际面板固定、进程重建后按原记录回查及单次开通。 [VPN 集成测试](../../services/vpn/internal/server/postgres_integration_test.go)

```sh
go test -tags=integration ./services/vpn/internal/server -run '^TestPostgreSQLVPN$' -count=1 -v
```

## Desk、Resource、AI、标签与事务发件箱

- Desk 在 PostgreSQL 版本化结构上验证公告租户隔离、逻辑删除及发布消息。报表目录保留历史可空审计时间和已提交修订。用例覆盖设计会话过期、跨租户及令牌绑定、撤权、引擎响应丢失后的同操作键恢复，以及外部模板和目录修订的一致性。 [公告验收](../../services/desk/test/postgres_integration_test.go) · [报表验收](../../services/desk/internal/report/postgres_integration_test.go)
- Resource 验证两个副本并行启用后只有一个默认配置，历史附件按上传时的存储读取与删除，已购附件使用独立授权签名。用例覆盖目录可见性、跨租户限制、旧签名失效和对象键兼容。 [附件验收](../../services/resource/test/postgres_integration_test.go) · [存储及下载验收](../../services/resource/internal/server/postgres_integration_test.go)
- AI 验证草稿、发布、并发修订、回滚及不可变快照，复用 System 服务解析实时权限。提示词大小写和重音匹配沿用基线排序规则。System 标签验证分类、父子关联、树结构约束与租户隔离。 [提示词验收](../../services/ai/test/postgres_integration_test.go) · [标签验收](../../services/system/test/tag_postgres_integration_test.go)
- 发件箱重新投递时复用持久信封中的消息 ID、产生时间、租户、链路与载荷。缺少原信封标识的记录以发件箱行 ID 作为稳定标识。System 按审计 ID 确认重复交付，缺少审计 ID 的历史消息可使用信封中的正整数 ID。真实数据库用例验证业务回滚、消费已提交但确认丢失、重建 Relay 后重投及单次落库。 [发件箱](../../pkg/mq/outbox.go) · [审计回归](../../services/system/internal/svc/audit_outbox_integration_test.go)

```sh
go test -tags=integration ./services/desk/test ./services/desk/internal/report ./services/resource/test ./services/resource/internal/server ./services/ai/test ./services/system/test ./services/system/internal/svc -run '^TestPostgreSQL(Desk|Resource|AI|SystemTags|AuditOutbox)' -count=1 -v
```
