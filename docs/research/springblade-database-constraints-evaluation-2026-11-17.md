# go-blade 数据库约束与基础字段评估

日期：2026-11-17。状态：评估建议，尚未实施。

对照对象是同级目录 **`D:/workspace/project/SpringBlade` 的当前工作区**，其 `pom.xml` 中项目版本和 blade-tool 版本均为 **5.0.1**。本报告核对 go-blade 当前工作区的实际代码，不以根 AGENTS.md 的功能描述代替实现证据；没有连接业务数据库，因此不能据此断言任何已部署数据库的真实结构或存量数据情况。

本次仅新增评估文档，没有修改业务代码、AGENTS.md、SQL 或执行真实数据库迁移。SpringBlade 的源码、精确依赖版本和例外取证见[配套研究](D:/workspace/project/go-blade/docs/research/springblade-database-primary-sources-2026-11-17.md)。

## 1. 结论

**建议引入与本地 SpringBlade 对齐的基础实体和数据库约束规范，并把约束落实到公共数据库模块、DDL 和检查流程。**

go-blade 已有大部分基础字段以及租户、审计元数据、DataScope 插件。当前主要问题是字段在模型中重复定义、写入行为不统一、逻辑删除缺少框架保障，以及初始化 SQL 和迁移结果不一致。只增加几条 AGENTS.md 文字或给所有表补同一套字段，不能解决这些问题。

建议优先顺序：**修正公共数据库写入行为 → 固定基础字段与表分类 → 补齐模型/DDL/索引差异 → 增加结构和行为检查。**

本文的“审计元数据”仅指已有的创建人、创建部门、创建/更新时间等基础字段，不涉及新增操作审计日志系统。

## 2. 本地 SpringBlade 值得迁入的约束

| 约束 | 本地证据 | 对 go-blade 的含义 |
| --- | --- | --- |
| 实体与基础服务配套 | [AGENTS.md:56](D:/workspace/project/SpringBlade/AGENTS.md:56) 要求 `TenantEntity/BaseEntity` 与 `BaseService/BaseServiceImpl` 配套；精确 5.0.1 依赖中的填充逻辑也位于基础服务 | 统一字段之外，还要约束通过什么路径创建、更新、删除 |
| 明确基础字段 | [数据库模板:75](D:/workspace/project/SpringBlade/doc/templates/database-design-template.md:75) 定义雪花 ID、五个元数据字段、`status`、`is_deleted`；租户业务实体增加 `tenant_id VARCHAR(12)` | 可以直接采用字段名称和语义，Go 使用结构体嵌入替代 Java 继承 |
| 按表用途决定基础字段 | 同一模板区分 `TenantEntity`、`BaseEntity` 与轻量关系表；本地源码确实存在轻量实体 | 不能强制日志、凭证、关系表都使用完整业务实体 |
| 自定义 SQL 承担隔离责任 | [AGENTS.md:59](D:/workspace/project/SpringBlade/AGENTS.md:59) 明确租户、逻辑删除和数据权限条件 | 公共插件不能被描述成覆盖所有 Raw SQL、JOIN 和无模型操作 |
| 数据库变更有完整设计 | [AGENTS.md:146](D:/workspace/project/SpringBlade/AGENTS.md:146) 要求字段、约束、索引、回填、业务键复用、升级、回滚与验证 | 当前规范中“插件已支持”不能替代逐表设计 |
| 全量与升级 SQL 同步 | [AGENTS.md:43](D:/workspace/project/SpringBlade/AGENTS.md:43) | go-blade 也必须保证两条初始化路径得到一致结构 |

需要保留三个事实边界：SpringBlade 5.0.1 的基础字段并非全部 `NOT NULL`；直接使用 Mapper 或自定义 SQL 不等于经过基础服务填充；未发现该版本基础实体和默认配置为所有表启用通用乐观锁。下面的非空、写入保护和检查建议，是 go-blade 的目标规范，不冒充 SpringBlade 已有能力。

## 3. go-blade 的现状与缺口

### 3.1 大部分业务表有字段，但模型契约没有收敛

| 对象 | 已核实情况 | 建议 |
| --- | --- | --- |
| `system.User`、`Notice`、资源服务 `Attach/OssConfig`、`Tag/TagCategory`、`Prompt` | 已有 ID、租户、五个元数据字段、状态、删除标记，分别重复声明 | 逐步嵌入公共基础实体，保持现有列名和对外字段不变 |
| `system.Tenant` | SQL 有五个元数据字段，模型只有创建/更新时间，缺创建人、创建部门、修改人 | 按全局管理业务实体补齐模型；保留租户元数据表的全局查询规则 |
| `system.Dict` | SQL 有 `create_dept`、`status`，模型未声明 | 补齐全局业务实体模型，不因它是全局字典就漏掉基础字段 |
| `system.Role`、`system.Menu` | SQL 有 `status`，模型未声明 | 明确状态是否应参与业务行为与契约，避免“列存在但应用忽略” |
| `auth.User` | 缺 `create_user/create_dept/update_user`；该模型用于注册创建等写操作 | 这是写模型缺口，插件无法填充未声明字段；匿名注册的创建主体另定规则 |
| `auth.Role/Tenant/Param`、`system.Attach` 等简化模型 | 另一个服务中的同表投影，字段少不一定错误 | 明确只读投影身份，不要求复制完整实体；一旦参与业务写入，必须遵守写模型契约 |
| `blade_report`、`blade_auth_client` | 有状态机、CAS 修订和幂等机制，但没有标准创建/更新元数据 | 作为可管理的长期业务目录，建议补元数据；保留其 `state/revision` 语义，不直接套用通用删除行为 |

证据：[系统模型](D:/workspace/project/go-blade/services/system/internal/model/model.go:11)、[认证模型](D:/workspace/project/go-blade/services/auth/internal/model/user.go:13)、[注册写入](D:/workspace/project/go-blade/services/auth/internal/logic/registerlogic.go:230)、[通知模型](D:/workspace/project/go-blade/services/desk/internal/model/notice.go:12)、[资源模型](D:/workspace/project/go-blade/services/resource/internal/model/resource.go:15)、[报表模型](D:/workspace/project/go-blade/services/desk/internal/report/model.go:7)、[客户端模型](D:/workspace/project/go-blade/services/auth/internal/model/client.go:7)。

### 3.2 字段存在不等于行为受到保障

以下使用当前公共插件和临时 Go 程序，在 SQLite 内存数据库中验证；没有操作真实业务表，临时程序已删除。

| 验证场景 | 实际结果 | 影响与建议 |
| --- | --- | --- |
| 用户 101 创建，用户 102 加载完整实体后 `Save` | `update_user` 仍为 101 | [审计更新钩子](D:/workspace/project/go-blade/pkg/database/audit.go:138) 遇到非零旧值会跳过；正常更新应刷新为当前主体，而非把历史值视为显式指定。资源配置已有[加载后 Save 路径](D:/workspace/project/go-blade/services/resource/internal/server/storage_management.go:171) |
| `is_deleted=1` 后使用普通模型查询 | 仍能查询到该行 | `is_deleted` 只是普通整数，现有业务靠手写条件过滤；应为纳管实体提供默认逻辑删除过滤 |
| 对含普通整数 `is_deleted` 的模型调用 GORM `Delete` | 记录被物理删除 | 新业务易误用；应为纳管实体统一软删除行为，物理清理使用显式入口 |
| 创建 `status=0`，表不在插件例外清单 | 被改成 1 | [公共插件](D:/workspace/project/go-blade/pkg/database/audit.go:113) 把零值当作未设置，并硬编码 outbox/prompt 表名例外；业务状态默认值应由业务模型/DDL 决定 |
| 上下文租户 100001，实体显式填写 100002 后创建 | 保留并写入 100002 | [租户填充](D:/workspace/project/go-blade/pkg/tenant/tenant.go:188) 仅补空值；建议普通写入拒绝实体与上下文租户不一致 |

这些是公共模块行为及调用契约缺口，**不等同于已证明现有 HTTP 接口可被外部攻击者利用**。当前 Handler 和业务代码可能已有额外校验，修复时仍需逐条核对。

另需明确：[TenantPlugin](D:/workspace/project/go-blade/pkg/tenant/tenant.go:131) 与 [DataScopePlugin](D:/workspace/project/go-blade/pkg/database/datascope.go:103) 依赖 GORM Statement 中的模型 Schema。无模型的 `Table(...).Updates(...)`、`Raw/Exec`、JOIN 及特殊扫描路径不得默认宣称受同样保护，应规定显式条件并做覆盖测试。

### 3.3 数据库结构和约束存在漂移

1. **全量与迁移覆盖不同。** [01_schema.sql](D:/workspace/project/go-blade/deploy/sql/01_schema.sql:15) 定义 23 张表；`000001` 至 `000017` 迁移合计创建 34 张不同表，不含迁移器自身的元数据表。客户端、邮箱、报表、浏览器会话等 11 张表没有进入全量快照。`security_revision`、`email_revision`、附件存储归属等后续列也未完整同步。
2. **旧表索引不同。** 全量 SQL 有 `uk_tenant_id`、用户查询索引、部门父级索引等，而 `000001` 基线只定义主键；后续迁移没有补齐所有相同索引。表名覆盖测试无法发现这种差异。
3. **大量基础列允许 NULL。** 例如已有业务表的 `is_deleted/status` 以及五个元数据字段；`DEFAULT 0` 并不等于 `NOT NULL`。对于 `is_deleted IS NULL` 的历史行，现有 `is_deleted=0` 查询会将其排除。是否存在此类存量数据尚未检查。
4. **部分唯一性只在应用层检查。** 例如岗位 `post_code`、顶部菜单 `code`、OSS `oss_code` 有查重逻辑，但其对应 SQL 普通索引不保证并发唯一；应逐项确认业务规则后补数据库唯一约束。角色别名、参数键和关系对也应明确是否唯一。
5. **已有强约束应保留。** 用户有效账号/邮箱已经通过 [000017](D:/workspace/project/go-blade/deploy/sql/migrations/000017_registration_identity_unique.up.sql:4) 的生成列唯一索引支持删除后复用；标签/提示词用永久占用编码的联合唯一键；OSS 已有单租户排他启用约束。不能概括为“项目没有唯一约束”。
6. **请求中仍可能执行 DDL。** [batch4a.go](D:/workspace/project/go-blade/services/system/internal/server/batch4a.go:369) 会在表不存在时 `AutoMigrate` 日志、顶部菜单等表。这会形成第三条结构来源，建议迁入部署阶段；迁移器维护自身元数据表不属于业务请求建表。

## 4. 推荐的基础字段契约

### 4.1 普通业务实体

| 字段 | 建议类型 | 创建/更新规则 |
| --- | --- | --- |
| `id` | MySQL `BIGINT`；Go `snowflake.ID` | 应用生成，正数、不可变，不使用自增；对外 JSON 继续用字符串 |
| `tenant_id` | `VARCHAR(12) NOT NULL`；Go `string` | 仅租户表必需；普通写入取安全上下文且不可变，不接受表单决定归属 |
| `create_user` | `BIGINT NOT NULL DEFAULT 0`；Go `snowflake.ID` | 创建时确定，普通更新不可修改；0 明确定义为系统或未认证主体 |
| `create_dept` | `BIGINT NOT NULL DEFAULT 0`；Go `snowflake.ID` | 创建时的部门快照，普通更新不可修改；0 表示无部门 |
| `create_time` | 新表建议 `DATETIME(3) NOT NULL`；Go `time.Time` | 创建时写入，不接受客户端赋值；存量表精度不强制一次切换 |
| `update_user` | `BIGINT NOT NULL DEFAULT 0`；Go `snowflake.ID` | 正常更新刷新当前主体；可信导入保留历史值须走显式路径 |
| `update_time` | 新表建议 `DATETIME(3) NOT NULL`；Go `time.Time` | 正常更新刷新，统一时区和时间来源 |
| `status` | `SMALLINT NOT NULL`；Go 整数枚举 | 每个业务定义值域和默认值；禁止公共插件统一写 1 |
| `is_deleted` | `SMALLINT NOT NULL DEFAULT 0` | 只允许 0/1；纳管实体默认过滤已删除行，统一逻辑删除 |

建议在 `pkg/database` 定义通用 `BaseEntity`（ID、五个元数据字段、状态、删除标记）和嵌入它的 `TenantEntity`（增加 TenantID），服务内部业务模型继续放在各自 `internal/model`。公共实体不包含业务字段，也不替代现有 DTO/VO。`status` 即便放进基类，也不能通过公共 GORM `default:1` 标签或插件抹掉业务合法零值。

不直接使用 `gorm.Model`，因为它的 ID 类型、时间列名称和 `deleted_at` 与现有 Blade 契约不一致。软删除可采用映射到 `is_deleted=0/1` 的专用字段类型或 SQL Clause 实现；需要覆盖 Query/Count/Update/Delete 等实际访问路径后才能称为统一保障。

对已部署数据库，以上是**目标规范**：添加 `NOT NULL` 前必须盘点 NULL、确认回填、兼容旧写入，再收紧约束；不得把未知创建人伪造成管理员。SpringBlade 当前的可空字段不能作为已满足该目标的证据。

时间规则建议逐步统一 UTC；当前 [GetDSN](D:/workspace/project/go-blade/pkg/database/database.go:89) 使用 `loc=Local`，不能直接声称项目已统一 UTC。时区切换要核对历史 DATETIME 的解释、MySQL session 时区和服务容器时区。

### 4.2 表分类与例外

| 类别 | 推荐要求 | 本项目示例 |
| --- | --- | --- |
| 租户业务表 | 完整基础字段 + tenant_id；声明 DataScope 是否适用 | user、dept、role、notice、attach、oss、post、tag、prompt |
| 全局业务表 | BaseEntity；全局属性显式登记 | tenant 元数据、平台菜单、系统字典 |
| 轻量关系表 | ID 或复合主键 + 必需关联 ID + 关系唯一约束；租户归属和父对象归属校验明确 | role_menu、top_menu_setting；补 tenant_id 与否单独迁移评估 |
| 追加日志/不可变快照 | 创建时间、主体、必要租户/链路字段；按不可变性决定是否保留完整基类 | API/异常日志、发布版本；不强加无意义的“修改人”行为 |
| 短效凭证/技术状态表 | 摘要/业务键、必要身份范围、有效期、幂等或重放约束 | 邮箱验证码、浏览器会话、outbox、schema_migrations |
| 外部系统同步目录 | 基础创建/更新元数据 + 专有 state/revision/lease 契约；删除与远端操作一致 | report、auth_client |
| 全局参考数据 | 稳定自然键及领域必需字段 | region，以行政区划 code 为键，无需补雪花 ID |

`create_dept` 是创建部门快照，`dept_id` 可能是当前业务归属部门，二者不能混用。现有 DataScope 优先选择 `dept_id`、再回退 `create_dept`，应逐模型明确过滤列。新增基础字段本身不代表自动启用了数据权限。

### 4.3 约束与索引

- 新表使用 `blade_`、小写下划线、InnoDB、utf8mb4；排序规则与业务键大小写规则同时确定，沿用当前规则前先确认编码是否区分大小写。
- 文档、ER 图和新建表 DDL 统一为 `id → 核心业务字段 → tenant_id → 基础元数据/删除字段`，沿用本地 SpringBlade 的业务信息优先原则；不为调整展示顺序重建存量表。
- 唯一性用数据库约束兜底，应用查重提供友好错误。租户内唯一使用 `(tenant_id, business_key)`，全局协议客户端 ID 等全局唯一键保留现有语义。
- 删除后不复用编码：使用租户+编码的永久唯一键；允许复用：使用已有 active_account/active_email 模式或等效方案。不要统一改成 `(tenant_id, code, is_deleted)`，这会在第二次删除同名记录时冲突。
- 关系表评估 `(role_id, menu_id)`、`(tenant_id, top_menu_id, menu_id)` 等关系唯一键；自定义 JOIN 必须验证关联双方归属，不能只过滤主表租户。
- 列表索引按真实查询设计，例如 `(tenant_id, is_deleted, create_time, id)`；数据权限高频查询再评估部门/创建人复合索引。不为每个基础字段机械创建单列索引。
- 乐观锁按业务并发需求启用，沿用已有 `lock_version/revision` CAS；安全修订号 `security_revision`、邮箱修订号与草稿修订号不能被统一版本字段替代。
- 跨服务不建立数据库外键。服务内是否使用物理外键按现有策略评估；不使用外键时，文档必须给出事务、父对象归属校验和删除规则。

## 5. 落地顺序与验收

| 阶段 | 修改范围 | 完成条件 |
| --- | --- | --- |
| P0：公共行为 | AuditPlugin、TenantPlugin、业务实体逻辑删除 | 加载后 Save 能更新操作者；合法 status=0 不被覆盖；普通业务写入拒绝跨租户；纳管实体普通查询不见已删除行，Delete 不物理删 |
| P1：约束规范 | 本项目 AGENTS.md 的数据库专节、`docs/database/` 规范/模板、公共基础实体 | 每张表可归类；每个业务状态有定义；只读投影、原生 SQL、系统任务、导入和物理清理的例外明确 |
| P1：逐表迁移 | Tenant/Dict/Role/Menu/Auth 写模型、report/client 元数据、缺失索引、NULL 清理 | 模型与 DDL 对齐；先扫描历史数据再收紧约束；保留既有安全修订与状态机 |
| P1：结构来源收敛 | 全量快照、增量迁移、请求期 AutoMigrate | 快照和迁移得到一致的业务结构；业务请求不执行 DDL；已执行历史迁移保持原校验和 |
| P2：持续检查 | 扩展现有检查/集成测试入口 | 覆盖结构等价、写入行为、隔离、软删除和并发唯一性，而不只是检查表存在 |

涉及 ORM 和软删除的修改按实体/服务逐步推广，不一次替换所有模型。尤其不能让新的软删除机制吞掉报表远端删除流程，或改变验证码单次消费和短效凭证的物理清理。

建议为结构等价验证创建两个隔离的 MySQL 8 测试库：一个执行全量快照，一个从空库执行完整迁移；比较 information_schema 中的列类型、长度、NULL、默认值、生成列表达式、主键/唯一键、索引及表选项。对于快照安装，需要同时定义如何登记匹配的迁移基线，不能在无版本记录的快照库中盲跑所有历史 ALTER。

迁移仍使用现有校验和机制，新增下一版本修正，不回写已执行历史 SQL。DDL 的具体执行和恢复策略应逐语句说明，不能仅凭迁移器外层 `Transaction` 就承诺整批 MySQL DDL 可事务回滚。发布采用先兼容字段/索引、回填核对、部署新写入、再收紧约束的顺序；多实例并发启动时还需明确迁移由单一发布作业执行。

### 建议纳入检查的可观察行为

1. 创建、批量创建、Map/Struct 更新、加载后 Save 的身份与时间正确，创建元数据不能被普通修改。
2. 业务合法 status=0 能保留；每个状态字段的默认值和迁移一致。
3. 同租户可读写，越租户读写无效；显式伪造租户创建被拒绝；声明的原生 SQL/关系查询也受验证。
4. 逻辑删除后的详情、列表、Count、更新和重复删除符合规则；技术凭证仍能按设计物理清理。
5. 同一租户并发创建相同业务键最多一个成功，不同租户互不影响；复用键经两轮删除重建仍正确。
6. MySQL 全量与迁移结构一致；旧数据升级、重复迁移、重复数据阻断、失败后恢复和代码回退有证据。

这些检查属于实施阶段的验收要求，本次没有宣称已经完成。

## 6. 本次执行的验证

- `pkg`：`go test ./database ./tenant ./migration -count=1`，通过。
- `pkg`：`go vet ./database ./tenant ./migration`，通过。
- `services/gateway`：`go test ./test -run '^TestDeploySQLMigrations_ApplyCleanly$' -count=1`，通过。首次读取默认 Go 缓存遇到权限错误，改用 TEMP 中独立缓存后通过。
- 该迁移测试使用 SQLite，且对 000017 使用等价表达式唯一索引；它不能代替真实 MySQL DDL 或两条初始化路径的结构等价验收。
- 临时 SQLite 程序复现第 3.2 节五项公共模块行为；未保留代码，也未修改现有测试。
- 未连接实际业务库、未运行 MySQL 迁移、未执行全工程检查。本次只有文档新增，以上定向验证用于支撑评估，不能作为实现已完成的结论。
