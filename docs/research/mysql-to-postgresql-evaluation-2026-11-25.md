# go-blade MySQL 迁移 PostgreSQL 评估

核对日期为 2026-11-25。依据当前工作区及数据库官方资料评估。生产数据库版本、数据量、慢查询、停机窗口和恢复目标均待核实。本次未运行数据库升级、迁移或压测。

## 结论

**优先离开已结束常规维护的 MySQL 8.0。当前证据下，有存量线上业务就优先评估 MySQL 8.4 LTS，整库迁移 PostgreSQL 可延后。** 如果仍在开发期、数据可重建，且团队已明确长期采用 PostgreSQL，当前是直接切换的较低成本窗口。若已有生产流量，数据库层租户隔离成为硬要求、目标平台明确统一到 PostgreSQL，或实测某条关键查询获得足以抵消切换成本的收益，才有较强的跨引擎迁移动机。

MySQL 官方将 8.0.46 列为 2026 年 4 月的 8.0 终止维护版本。Oracle 对 MySQL 8.4 的支持表列出 Premier Support 至 2029 年 4 月、Extended Support 至 2032 年 4 月，具体权益取决于部署渠道和支持合同。官方支持从 8.0 到 8.4 LTS 的原地升级、逻辑导入和复制，建议先用 MySQL Shell Upgrade Checker 检查。项目全量 Compose 还使用了 `--default-authentication-plugin=mysql_native_password`，这个服务端选项已在 8.4 移除，旧认证插件也已默认禁用。升级需在独立环境验证数据库账号、认证配置和启动参数。若生产使用托管 MySQL，支持期限以供应商为准，例如 Oracle HeatWave 的 8.0 特定延期到 2027 年 4 月。 [MySQL 8.0 发布说明](https://dev.mysql.com/doc/relnotes/mysql/8.0/en/) · [Oracle 支持策略](https://www.oracle.com/assets/lsp-tech-chart-069290.pdf) · [MySQL 8.4 升级路径](https://dev.mysql.com/doc/refman/8.4/en/upgrade-paths.html) · [MySQL 8.4.0 发布说明](https://dev.mysql.com/doc/relnotes/mysql/8.4/en/news-8-4-0.html) · [HeatWave 延期公告](https://blogs.oracle.com/mysql/extending-mysql-8-0-support-in-mysql-heatwave) · [全量 Compose](../../deploy/docker-compose/docker-compose.yml#L5)

## PostgreSQL 可以带来的收益

| 能力 | 在 go-blade 的价值和成立条件 |
| --- | --- |
| 部分唯一索引 | 可直接表达「仅有效记录唯一」，省去部分辅助生成列。适用于用户有效邮箱全局唯一、VPN 每租户有效订阅占位、每租户有效受管配置键。三项已由 MySQL 生成列和唯一索引约束，收益主要是约束表达和维护简化；迁移时要保留原有作用域、归一化、空值和删除复用语义。 [PostgreSQL 部分索引](https://www.postgresql.org/docs/18/indexes-partial.html) · [MySQL 生成列索引](https://dev.mysql.com/doc/refman/8.4/en/create-table-secondary-indexes.html) · [邮箱](../../deploy/sql/migrations/000031_email_account_identity.up.sql) · [VPN 订阅](../../deploy/sql/migrations/000034_vpn_subscriptions.up.sql) · [配置键](../../deploy/sql/migrations/000035_managed_param_storage.up.sql) |
| 行级安全策略（RLS） | 能在数据库层增加租户隔离，覆盖使用相同应用角色执行的常规 ORM 和原生 SQL。需要让应用角色受策略约束，控制表所有者及 `BYPASSRLS` 权限，并验证租户上下文在连接池里的事务边界、无租户上下文和授权跨租户路径。现有 Blade RBAC、DataScope、逻辑删除及全局表规则仍需按业务维持。 [PostgreSQL RLS](https://www.postgresql.org/docs/18/ddl-rowsecurity.html) · [TenantPlugin](../../pkg/tenant/tenant.go) · [DataScope](../../pkg/database/datascope.go) |
| `JSONB` 与 GIN、`pg_trgm` | 按 JSON 内容筛选、索引或搜索时更有价值。当前 Commerce 展示快照主要由 Go 反序列化，直接改类型的收益有限。已有的用户和商品包含匹配可作为 `pg_trgm` 的试点，需以实际中英文关键词、短词、租户过滤和真实数据量验证。MySQL 也支持 JSON 及基于表达式、生成列和部分数组查询的索引。 [PostgreSQL JSON 类型](https://www.postgresql.org/docs/18/datatype-json.html) · [PostgreSQL pg_trgm](https://www.postgresql.org/docs/18/pgtrgm.html) · [MySQL 索引](https://dev.mysql.com/doc/refman/8.4/en/create-index.html) · [商城快照](../../services/commerce/internal/catalog/service_binding.go) · [用户查询](../../services/system/internal/server/systemserver.go#L467) · [商品查询](../../services/commerce/internal/catalog/catalog.go#L611) |
| 运维统一 | Hydra 可选编排已有 PostgreSQL 16、独立数据库和独立迁移入口。若两个系统确实共同部署，且能复用托管、监控和恢复体系，统一引擎可降低运维种类。生产应用和 Hydra 应各自维持数据库角色及权限边界。 [Hydra Compose](../../deploy/docker-compose/docker-compose.hydra.yaml) |

当前报表预览通过受权 System RPC 取数，再调用 jsreport 渲染。System 的月度报表实现有 5,000 行上限并在 Go 中聚合，查询下推与索引需要单独评估。性能判断应以同等资源和代表性数据对比业务接口 p95/p99、吞吐、锁等待及失败率。 [报表预览实现](../../services/desk/internal/report/server.go#L323) · [月度报表取数与聚合](../../services/system/internal/server/report.go#L35)

## 迁移成本与语义风险

| 范围 | 已有耦合与验收重点 |
| --- | --- |
| 接入和部署 | GORM 支持 PostgreSQL，纯 GORM CRUD 有复用空间。仓库 `InitGorm` 和 DSN 构造固定使用 MySQL，运行配置有 `MYSQL_*` 参数。全量、最小和测试 Compose 的 MySQL 镜像分别是 8.0.33、8.0.43、8.0.43。切换涉及配置、连接凭据、迁移 Job 和真实数据库 CI。Commerce 启动时的关键表检查目前只对 MySQL 生效，目标库也应具备等效就绪检查。 [GORM 文档](https://gorm.io/docs/connecting_to_the_database.html) · [数据库初始化](../../pkg/database/database.go#L88) · [配置](../../pkg/config/config.go#L498) · [全量 Compose](../../deploy/docker-compose/docker-compose.yml) · [最小 Compose](../../deploy/docker-compose/minimal.yml) · [测试 Compose](../../deploy/docker-compose/testing.yml) · [迁移 Job](../../deploy/k8s/03-migration-job.yaml) · [CI](../../.github/workflows/ci.yml#L75) · [Commerce 就绪检查](../../services/commerce/internal/svc/servicecontext.go#L123) |
| 建表、种子及演进 | `go.work` 当前包含 10 个模块，其中 8 个服务模块。`01_schema.sql` 有 56 条建表声明，版本化入口有 38 个 SQL 文件。两入口需交叉核对，例如 000014 中有 `blade_report_design_session` 建表，快照中缺少该表。MySQL 的排序规则、生成列、`ON UPDATE CURRENT_TIMESTAMP`、`INSERT IGNORE` 和 `ON DUPLICATE KEY UPDATE` 要逐类迁移，VPN 面板绑定同时依赖 `UTC_TIMESTAMP(3)`。Commerce 的 `information_schema` 校验、迁移锁和历史校验也要提供目标数据库的等效行为。保留 MySQL 历史文件和校验和，另建可独立初始化的 PostgreSQL 基线，并以实际生产结构核验。 [工作区](../../go.work) · [Schema 快照](../../deploy/sql/01_schema.sql) · [种子数据](../../deploy/sql/02_seed_data.sql) · [版本化迁移](../../deploy/sql/migrations) · [报表迁移](../../deploy/sql/migrations/000014_report_catalog.up.sql) · [VPN 面板绑定](../../services/vpn/internal/server/panel_plans.go#L45) · [迁移器](../../pkg/migration/migration.go) · [Commerce 结构校验与迁移锁](../../services/commerce/internal/schema/schema.go) · [MySQL INSERT](https://dev.mysql.com/doc/refman/8.4/en/insert.html) · [PostgreSQL INSERT](https://www.postgresql.org/docs/18/sql-insert.html) |
| 并发、重试及幂等 | InnoDB 默认 `REPEATABLE READ`，PostgreSQL 默认 `READ COMMITTED`，影响未指定隔离级别的路径。Commerce 事务入口已显式选用 `READ COMMITTED`，但仍按 MySQL 1213/1205 重试、按 1062 判断重复键。VPN 订阅有专门错误处理，邮箱流程有原生 SQL 及行锁。应重新验证快照可见性、竞争下的锁和 `RowsAffected`、异常后整事务或保存点处理，以及唯一冲突、死锁和序列化失败的归类。优先验证积分与库存、重复交付和发件箱、登录与密码重置、VPN 订阅占位及幂等。 [MySQL 隔离级别](https://dev.mysql.com/doc/refman/8.4/en/innodb-transaction-isolation-levels.html) · [PostgreSQL 隔离级别](https://www.postgresql.org/docs/18/transaction-iso.html) · [PostgreSQL 错误码](https://www.postgresql.org/docs/18/errcodes-appendix.html) · [PostgreSQL 保存点](https://www.postgresql.org/docs/18/sql-rollback-to.html) · [Commerce 事务](../../services/commerce/internal/domain/session.go#L166) · [VPN 订阅](../../services/vpn/internal/server/subscriptions.go#L192) · [邮箱流程](../../services/auth/internal/logic/email_flow.go#L338) |
| 数据一致性 | 库中同时使用 `utf8mb4_general_ci` 和 `utf8mb4_bin`。迁移须按字段保留账号、邮箱、配置键、VPN/商城业务键的比较和唯一性语义，并核对大小写、重音、尾随空格、历史 NULL、时间精度与时区、雪花 ID 和二进制密文的原值。现有 `DATETIME` 需按字段确定是否是绝对时刻；直接换成 `timestamptz` 前须确认源时区。 [Schema 快照](../../deploy/sql/01_schema.sql) · [Commerce Schema](../../deploy/sql/migrations/000020_commerce_points_schema.up.sql) · [PostgreSQL 排序规则](https://www.postgresql.org/docs/18/collation.html) · [PostgreSQL 时间类型](https://www.postgresql.org/docs/18/datatype-datetime.html) |
| 运维和切换 | PostgreSQL 需要重新演练备份、恢复、监控、容量及主版本升级。高更新表需观测 autovacuum、长事务与空间回收。社区每个主版本支持五年，选型需核对托管和扩展兼容性。目标库开放写入前可恢复原库写入，开放后需反向同步或经对账重放新增写入才能无损切回。 [PostgreSQL VACUUM](https://www.postgresql.org/docs/18/routine-vacuuming.html) · [PostgreSQL 版本策略](https://www.postgresql.org/support/versioning/) |

## 决策条件

1. **有生产存量，当前诉求为版本维护。** 确认生产 MySQL 版本、支持合同和认证参数。对 8.4 先运行兼容预检，演练备份还原、历史迁移和真实 MySQL 集成测试，再安排发布。 [8.4 升级路径](https://dev.mysql.com/doc/refman/8.4/en/upgrade-paths.html) · [集成入口](../../scripts/integration.go)
2. **数据可重建且 PostgreSQL 已确定为长期方向。** 可以直接切换。以目标库的独立基线跑空库建表、种子、关键业务和并发场景，随后用代表性 MySQL 快照验证数据转换，逐步收敛到单一业务引擎。
3. **有生产存量且存在明确 PostgreSQL 收益。** 先用真实或脱敏样本对比一条代表性查询、一个部分唯一约束或一张启用 RLS 的租户表，衡量业务收益及迁移量。按停机目标选择一次性停写导入，或全量导入后用变更数据捕获追平再短时停写。正式切换前演练流程，核对主键集合、关键账本余额和业务约束，记录停机耗时并验证回退路径。
