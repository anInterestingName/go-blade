# 基础字段补齐：首轮实施

日期：2026-11-17。依据：根 AGENTS.md §3.5；背景见 [SpringBlade 对照评估](../research/springblade-database-constraints-evaluation-2026-11-17.md)。

## 范围与字段

| 写模型 / 表 | 本轮补齐 | 数据库结构变化 |
| --- | --- | --- |
| System Tenant / blade_tenant | create_user、create_dept、update_user | 列已存在，本轮补模型映射 |
| System Menu / blade_menu | status | 列已存在，本轮补模型映射 |
| System Role / blade_role | status | 列已存在，本轮补模型映射 |
| System Dept / blade_dept | status | 列已存在，本轮补模型映射 |
| System Dict / blade_dict | create_dept、status | 列已存在，本轮补模型映射 |
| Auth User / blade_user | create_user、create_dept、update_user | 列已存在，本轮补模型映射 |
| Auth ClientRecord / blade_auth_client | create_user、create_dept、create_time、update_user、update_time | 新增5列，000018 |
| Desk report.Record / blade_report | create_user、create_dept、create_time、update_user、update_time | 新增5列，000019 |

共8个写模型、21个字段。业务实体继续位于各服务 internal；这轮保留显式字段，公共 BaseEntity/TenantEntity 尚未落地，后续按使用路径逐步收敛。

已存在的业务列保持原有可空约束，新增的模型声明与现有DDL一致；不在补齐模型字段时通过 AutoMigrate 提前收紧旧列，避免历史NULL导致失败。非空治理另行盘点和迁移。

两张目录通过 state 管理 ready、pending、failed、deleted 等业务生命周期，revision 及租约维持并发和幂等；不额外增加另一套 status/is_deleted。客户端操作表、设计会话等技术状态表按其独立生命周期保留精简字段。

角色、菜单、部门、字典的 status 补齐模型读写能力，不改变现有 RPC/HTTP 参数和权限判定。只读投影仍允许精简字段。

## 新增列定义与历史兼容

| 列 | MySQL | 允许空 / 默认值 | 语义 |
| --- | --- | --- | --- |
| create_user | BIGINT | 否 / 0 | 创建人；历史未知、系统及匿名流程使用0 |
| create_dept | BIGINT | 否 / 0 | 创建部门快照；历史未知或无部门使用0 |
| create_time | DATETIME(3) | 是 / NULL | 新写入填真实时间，历史未知保留NULL |
| update_user | BIGINT | 否 / 0 | 最近修改人；历史未知或系统主体使用0 |
| update_time | DATETIME(3) | 是 / NULL | 新写入填真实时间，历史未知保留NULL |

未知人员不回填管理员；未知时间不使用迁移时间，也不由雪花ID猜测。时间暂时可空是存量兼容例外，模型使用 *time.Time 保留 NULL 语义；待历史来源和旧版本写入均可确认后，再评估收紧约束。人员ID使用 snowflake.ID。

新版本默认复用 database.InitGorm 挂载的 AuditPlugin 和 GORM 时间填充。报表/客户端的现有更新路径使用空模型加白名单更新字段，保留创建元数据并刷新修改元数据；幂等回放没有业务修改时不改时间。人员填充依赖启用审计元数据插件及可信上下文，系统/匿名上下文的人员保持0。

## 迁移与回退

1. 发布前确认目标库已经应用000017及之前版本；核对迁移记录和校验和，保留备份。
2. 通过既有 migration.Runner 执行000018和000019。每版只包含一张表的一条 MySQL 8 多列 ALTER，分别记录版本，不修改历史SQL。
3. 核对新增列与原 state/revision/租约及业务唯一键后，部署 Auth、Desk 和相关服务新代码。
4. 本轮只增加列，旧代码忽略新增列，代码回退保留新增列即可；禁止直接丢弃已产生的创建/更新元数据。

如果迁移失败，停止发布并核对表结构与版本记录。MySQL单条ALTER具备原子性，但DDL成功与迁移版本记录落库不是跨语句原子操作；异常中断时须核实列是否齐全，再按既有迁移校验和核对和人工恢复流程处理，不盲目重跑或改写历史文件。

全量快照同步两张目录表。受影响表的字段类型、NULL、默认值、生成规则、主键及索引与迁移结果保持一致；字段物理顺序按新契约优先呈现业务信息，不为对齐顺序重建历史表。其他表的既有快照漂移由独立结构治理处理，本轮不宣称全库已一致。快照安装也仍需明确其迁移基线，不能直接叠加历史ALTER。

## 验证要求与边界

- System/Auth 模型测试：身份元数据、创建部门、业务状态真实落库，修改人变化时创建元数据保持不变，匿名写入不伪造身份。
- Report/Client 服务测试：创建、失败恢复、重试、幂等回放和远端删除保持原状态机，并正确持久化元数据。
- SQLite 迁移测试：保留既有快速检查；多列ALTER采用等价的逐列形式，仅作单元验证。
- MySQL 集成测试 TestIntegration_DirectoryBaseFieldsMigration：从000017前态插入历史记录，升级后保留状态/修订及未知元数据，重复迁移幂等，并比较两张目录表的全量与升级结构；已接入 scripts/integration.go 的迁移检查阶段。
- 工程检查：scripts/check.ps1。

本轮没有修复全局 AuditPlugin 加载后 Save 保留旧操作者、统一软删除、租户写入一致性、请求期 AutoMigrate 或全部索引漂移；这些是契约明确的后续收敛项。本轮涉及的目录写入不使用加载后 Save 路径。

## 已执行验证

2026-11-17 完成以下检查：

- `scripts/check.ps1 -ReportDir dist/base-fields-validation` 全部通过：gofmt、8个模块的 go vet，以及7个适用模块的 go test；API模块按脚本约定只检查契约和静态分析。
- 隔离 MySQL **8.4.11** 上，`TestIntegration_ApplyMigrations` 和 `TestIntegration_DirectoryBaseFieldsMigration` 均通过，覆盖空库001～019、从017到019的历史升级、重复迁移和两张目录表的结构比较。
- 新增的系统/Auth模型及Report/Client服务持久化测试全部通过。统一回归发现的旧NULL列与提前NOT NULL声明冲突已修正，现有无MQ写入及权限撤销回归通过。
- MySQL测试仅在本任务临时容器和测试生成的隔离库执行，未操作现有 SpringBlade/go-blade 业务库；测试生成的数据库和临时容器已清理。

本地检查日志保存在 `dist/base-fields-validation/check-final.log`，隔离 MySQL 检查日志保存在 `dist/base-fields-validation/mysql.log`。

## 本地业务库迁移结果

2026-11-17 22:51:02（Asia/Shanghai），已在本地 `springblade-mysql` 容器的 **blade_go** 库执行000018、000019，版本由000017升级至000019。执行前，001～017的历史校验和均与仓库一致；没有执行全量初始化脚本。

- 通过现有 `pkg/migration.Runner` 执行，持有本轮迁移会话锁，并核对备份校验和及迁移前字段状态。
- 两张目标表原有及迁移后记录数均为0；没有修改其他业务表的数据。
- 新增10列的类型、默认值和NULL约束核验通过，原有主键、客户端唯一键、租户索引及报表创建幂等唯一键保留。
- 迁移表中的001～019全部校验和复核通过；重复执行未产生新迁移。
- 迁移前已备份两张目标表及迁移记录，备份保存在 `dist/database-migration/go-blade-fields-20261117-144857/before.sql`（6910字节）。SHA-256：`e3419ca8ef8f9fd54d41b743e7b001a5c67421b7c191af40e454fff87683c65c`。
- 执行回执及结构核验分别保存在同目录 `receipt.json`、`verification.tsv`。这些本地运维文件位于Git忽略的dist目录。

此记录仅表示本地 blade_go 库已升级；其他部署环境须分别核对和执行其迁移。
