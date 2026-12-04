# 本地 SpringBlade 数据库约束取证（2026-11-17）

本报告只记录同级本地 `D:/workspace/project/SpringBlade` 的工程约束与实际实现，供 go-blade 数据库规范评估引用。未修改 SpringBlade，未连接数据库，未执行迁移、服务启动或 Maven 测试。以下“已实现”仅指静态源码或 SQL 脚本中可见，不代表目标环境已经部署。

## 1. 取证范围与版本

- 本地 SpringBlade HEAD：`a8ae7433550363c6324f79ba9b493739a21b2912`。当前工作树有本地扩展，不能把全部现状归因于上游发布版。
- 根 [pom.xml](D:/workspace/project/SpringBlade/pom.xml:12) 中 `revision` 与 `blade.tool.version` 均为 `5.0.1`。
- 基类按本机 Maven 缓存中精确版本的 [blade-starter-mybatis-5.0.1-sources.jar](C:/Users/liyu/.m2/repository/org/springblade/blade-starter-mybatis/5.0.1/blade-starter-mybatis-5.0.1-sources.jar) 核对，而不是按最新 master 推断。该文件 SHA-256：`E3BFF6C89584D15970B48434AADD5412A55CD4E5F8240F8976011C35A632C5D1`。
- 本机另有 `D:/workspace/project/java/blade-tool`，但其根 POM 为 `4.6.0`，不作为 `5.0.1` 的精确实现依据。
- 租户 starter 的本机 `5.0.1` 缓存只有二进制 JAR，没有 sources.jar；本报告将配置源码证据与二进制方法证据分开说明。
- 不据此推断商业版 BladeX 的字段、插件或数据库约束。

## 2. 本地工程已有的明确规范

[SpringBlade AGENTS.md §5.7](D:/workspace/project/SpringBlade/AGENTS.md:146) 要求数据库设计同时说明 ER、字段、约束、索引、全量 SQL、升级 SQL、迁移顺序、回滚和验证，约定雪花主键、`tenant_id VARCHAR(12)`、框架基础字段、`status`、`is_deleted`、InnoDB 与 utf8mb4。

同一段还规定：

1. 字段列顺序优先展示业务：`id` → 核心业务字段 → `tenant_id` → 框架基础字段；ER、字段清单和 DDL 一致。业务版本号与状态控制可置于业务字段区。
2. 租户表要说明 Entity 基类和 `blade.tenant.tables` 配置，自定义 SQL 明确租户、逻辑删除条件。
3. 唯一键、并发处理、历史回填、逻辑删除后的业务键复用必须写清方案。
4. 数据库变更必须同步 `blade.mysql.all.create.sql` 和对应升级 SQL，不能只改实体。

[AGENTS.md §4](D:/workspace/project/SpringBlade/AGENTS.md:55) 还明确 `TenantEntity/BaseEntity` 与 `BaseService/BaseServiceImpl` 配套，轻量实体沿用 `IService/ServiceImpl`，写操作说明事务、幂等、唯一约束、锁或版本校验。

## 3. 框架基类的精确基础字段

来源为上述 `5.0.1-sources.jar` 内的 `org/springblade/core/mp/base/BaseEntity.java`（41—106 行）与 `TenantEntity.java`（30—36 行）。这里的“行号”是 JAR 内源码条目的行号，并非 JAR 文件本身的行号。

| 数据库列 | Java 字段/类型 | 框架含义与证据 |
| --- | --- | --- |
| `id` | `Long id` | 主键，`@TableId(type=ASSIGN_ID)`，`ToStringSerializer`（BaseEntity 46—49 行） |
| `create_user` | `Long createUser` | 创建人，Long 对外字符串序列化（54—57 行） |
| `create_dept` | `Long createDept` | 创建部门，Long 对外字符串序列化（62—65 行） |
| `create_time` | `Date createTime` | 创建时间，统一日期时间格式（70—74 行） |
| `update_user` | `Long updateUser` | 更新人，Long 对外字符串序列化（79—82 行） |
| `update_time` | `Date updateTime` | 更新时间（87—91 行） |
| `status` | `Integer status` | 业务状态，基类注释正常值为 1（93—98 行） |
| `is_deleted` | `Integer isDeleted` | 逻辑删除，`@TableLogic`，0 未删除、1 已删除（100—106 行） |
| `tenant_id` | `String tenantId` | `TenantEntity extends BaseEntity`，仅额外增加此字段（TenantEntity 30—36 行） |

`BaseEntity` 没有 `update_dept`、`deleted_at`、`delete_user`、通用 `version`、`sort` 或 `remark`。这些不能因为某些业务表包含便升级为 SpringBlade 基类固有字段。SQL 类型、NULL、默认值仍须由各表 DDL 决定，Java 继承不等于数据库已建立约束。

## 4. 基础字段填充的真实执行边界

同一个源码包中 `org/springblade/core/mp/BladeMetaObjectHandler.java` 的 `insertFill`（31—33 行）和 `updateFill`（36—38 行）均为空实现。不能把它描述为已覆盖所有 ORM 写入的自动审计填充。

真正可见的基础字段处理在 `org/springblade/core/mp/base/BaseServiceImpl.java`：

- `save` / `saveBatch` 分别先调用 `resolveSave`（70—78 行）；`updateById` / `updateBatchById` 先调用 `resolveUpdate`（82—90 行）；`saveOrUpdate` 按主键是否为空分流至前述方法（94—99 行）。
- `resolveSave`（118—132 行）：存在登录用户时设置创建人、创建部门（取第一个部门）和更新人；覆盖创建、更新时间为当前时间；仅当 `status` 为 null 时填正常值；将 `isDeleted` 设为未删除。
- `resolveUpdate`（135—140 行）：存在登录用户时设置更新人，并设置当前更新时间。

因此应继承与调用路径配套。直接 Mapper 写入、自定义 SQL、其他未被这些 override 覆盖的写法，不能仅凭继承 `BaseEntity` 假定字段已填。无用户上下文时也不能据此声称创建人、部门必有值。实际新模块自定义更新语句显式填写 `update_user` / `update_time`，见 [TagCategoryMapper.xml](D:/workspace/project/SpringBlade/blade-service/blade-system/src/main/java/org/springblade/system/mapper/TagCategoryMapper.xml:52)。

## 5. 近期本地业务模块是更适合参考的完整样本

| 样本 | 实体继承 | 实际 DDL 与约束 |
| --- | --- | --- |
| 标签分类 | [TagCategory extends TenantEntity](D:/workspace/project/SpringBlade/blade-service-api/blade-system-api/src/main/java/org/springblade/system/entity/TagCategory.java:35) | [全量 SQL 1002 行](D:/workspace/project/SpringBlade/doc/sql/blade/blade.mysql.all.create.sql:1002)：业务编码/名称非空；`tenant_id VARCHAR(12) NOT NULL DEFAULT '000000'`；`status INT NOT NULL DEFAULT 1`；`is_deleted INT NOT NULL DEFAULT 0`；`lock_version BIGINT NOT NULL DEFAULT 0`；唯一 `(tenant_id, category_code)`；列表索引 `(tenant_id, is_deleted, sort, create_time, id)` |
| 标签 | [TagDefinition extends TenantEntity](D:/workspace/project/SpringBlade/blade-service-api/blade-system-api/src/main/java/org/springblade/system/entity/TagDefinition.java:35) | [全量 SQL 1025 行](D:/workspace/project/SpringBlade/doc/sql/blade/blade.mysql.all.create.sql:1025)：同类基础字段；唯一 `(tenant_id, category_id, tag_code)`；树/父节点/有效选项索引 |
| AI 提示词 | [Prompt extends TenantEntity](D:/workspace/project/SpringBlade/blade-service-api/blade-ai-api/src/main/java/org/springblade/ai/prompt/entity/Prompt.java:39) | [全量 SQL 885 行](D:/workspace/project/SpringBlade/doc/sql/blade/blade.mysql.all.create.sql:885)：唯一 `(tenant_id, prompt_code)`；`lock_version`、`draft_revision`、发布版本字段；`status` 是 0 草稿/1 已发布/2 已停用，默认 0；`create_user NOT NULL` 在此模块兼作所有者 |
| 提示词发布版本 | [PromptVersion extends TenantEntity](D:/workspace/project/SpringBlade/blade-service-api/blade-ai-api/src/main/java/org/springblade/ai/prompt/entity/PromptVersion.java:40) | [全量 SQL 917 行](D:/workspace/project/SpringBlade/doc/sql/blade/blade.mysql.all.create.sql:917)：唯一 `(tenant_id, prompt_id, version_no)`；快照和发布字段；没有 `lock_version`，不能泛化为每张表必须具备版本锁字段 |
| 用户模型配置 | [AiModelConfig extends TenantEntity](D:/workspace/project/SpringBlade/blade-service-api/blade-ai-api/src/main/java/org/springblade/ai/modelconfig/entity/AiModelConfig.java:35) | [全量 SQL 1105 行](D:/workspace/project/SpringBlade/doc/sql/blade/blade.mysql.all.create.sql:1105)：`owner_user_id` 与 `create_user` 分开；唯一 `(tenant_id, owner_user_id, model_code)`；`status` 默认 0；`lock_version` 控制并发 |

近期模块仍允许基础记录信息的 NULL，例如标签的 `create_user/create_dept/create_time/update_user/update_time`；不应报告为“SpringBlade 已经要求所有基础字段 NOT NULL”。参见 [标签数据库设计](D:/workspace/project/SpringBlade/doc/database/DB-REQ-2026-002-tag-category-management.md:93)。

标签设计明确 `create_dept` 只是框架基础字段，标签数据可见范围由租户决定，不自动按创建人或部门过滤。AI 模型配置又将所有者单独建模。因此“创建部门 = 所有业务默认部门权限条件”“创建人 = 所有业务所有者”都不是普适规则。参见 [标签设计 268 行起](D:/workspace/project/SpringBlade/doc/database/DB-REQ-2026-002-tag-category-management.md:268)及上述模型配置 DDL。

## 6. 并发、逻辑删除与唯一性

`5.0.1-sources.jar` 中 `MybatisPlusConfiguration.java`（80—97 行）的默认拦截器集合只可见租户和分页配置，不能据此声称 SpringBlade 全表默认启用 MyBatis-Plus 乐观锁。本次检索本地业务源码也未见统一 `@Version` 使用；这里只限定本次核对范围，不排除部署环境另有自定义配置。

近期标签和提示词模块的并发控制是显式 SQL：`SET lock_version = lock_version + 1`，并在 `WHERE` 同时检查 `tenant_id`、主键、预期版本和 `is_deleted=0`。删除也通过同样的版本条件更新 `is_deleted`，同时记录更新人和时间。参见 [TagCategoryMapper.xml 52 行](D:/workspace/project/SpringBlade/blade-service/blade-system/src/main/java/org/springblade/system/mapper/TagCategoryMapper.xml:52)、[PromptMapper.xml 60 行](D:/workspace/project/SpringBlade/blade-service/blade-ai/src/main/java/org/springblade/ai/prompt/mapper/PromptMapper.xml:60)。

标签编码唯一键不包含 `is_deleted`，设计明确“逻辑删除后仍占用原编码”；它不是“只约束未删除记录”。[标签数据库设计 111 行](D:/workspace/project/SpringBlade/doc/database/DB-REQ-2026-002-tag-category-management.md:111)与 [152 行](D:/workspace/project/SpringBlade/doc/database/DB-REQ-2026-002-tag-category-management.md:152)均有明确说明。

已有用户表也建立 `(tenant_id, account)` 唯一键，升级脚本先检查归一化重复账号、空租户、空账号，明确不能自动猜测历史归属，再加唯一索引。参见 [全量用户表](D:/workspace/project/SpringBlade/doc/sql/blade/blade.mysql.all.create.sql:819)、[用户注册升级 SQL](D:/workspace/project/SpringBlade/doc/sql/blade/blade.mysql.upgrade.5.0.1.user-registration.sql:1)。

## 7. 租户字段与拦截器纳管是两个条件

[doc/nacos/blade.yaml](D:/workspace/project/SpringBlade/doc/nacos/blade.yaml:123) 配置列名 `tenant_id`，并把公告、提示词/版本、标签分类/标签、AI 供应商/模型配置加入 `blade.tenant.tables`。规范同时要求租户表说明该配置，见 [AGENTS.md 152 行](D:/workspace/project/SpringBlade/AGENTS.md:152)。

精确本机二进制 [blade-starter-tenant-5.0.1.jar](C:/Users/liyu/.m2/repository/org/springblade/blade-starter-tenant/5.0.1/blade-starter-tenant-5.0.1.jar) 的 `BladeTenantProperties` 构造器还可见内置表名单：`blade_notice`、`blade_post`、`blade_log_api`、`blade_log_error`、`blade_log_usual`。`BladeTenantHandler.ignoreTable` 字节码读取配置名单和内置名单，并检查忽略上下文与有效租户上下文。这部分是 `javap -c -p` 的字节码取证，无本机 5.0.1 tenant 源文件行号；不能把 YAML 中未重复出现内置表误判为未纳管，也不能把“表有 tenant_id”直接等同于“任何调用路径都强制隔离”。

近期自定义 SQL 主动带租户和逻辑删除条件，例如 [TagCategoryMapper.xml 11 行](D:/workspace/project/SpringBlade/blade-service/blade-system/src/main/java/org/springblade/system/mapper/TagCategoryMapper.xml:11)。这比只依赖继承或字段存在更明确。

## 8. 旧表与轻量模型例外必须保留事实

| 例子 | 实际情况 | 对评估的含义 |
| --- | --- | --- |
| [blade_dept](D:/workspace/project/SpringBlade/doc/sql/blade/blade.mysql.all.create.sql:190)、[Dept.java](D:/workspace/project/SpringBlade/blade-service-api/blade-system-api/src/main/java/org/springblade/system/entity/Dept.java:38) | 有租户和逻辑删除；没有完整的创建/更新基础字段；实体 `implements Serializable` | 不能说现有所有业务实体都继承 BaseEntity |
| [blade_dict](D:/workspace/project/SpringBlade/doc/sql/blade/blade.mysql.all.create.sql:214)、[blade_menu](D:/workspace/project/SpringBlade/doc/sql/blade/blade.mysql.all.create.sql:361)、[blade_role](D:/workspace/project/SpringBlade/doc/sql/blade/blade.mysql.all.create.sql:610) | 采用轻量字段集，通常仅包含部分通用控制字段 | 近期规范与全部历史表并不完全一致 |
| [blade_role_menu](D:/workspace/project/SpringBlade/doc/sql/blade/blade.mysql.all.create.sql:632) | 只有 `id/menu_id/role_id`，只有主键，无完整基础字段、租户列或关系复合唯一键 | 不能机械推广完整九字段，旧结构也不是理想数据库约束模板 |
| [blade_log_api](D:/workspace/project/SpringBlade/doc/sql/blade/blade.mysql.all.create.sql:261) | 用自身日志字段、`create_by/create_time`，不是 BaseEntity 完整集合 | 追加日志应有独立字段画像 |
| [blade_region](D:/workspace/project/SpringBlade/doc/sql/blade/blade.mysql.all.create.sql:552) | 以行政区划 `code` 为主键 | 存在自然主键例外，不是每表都必须雪花 `id` |
| [blade_notice](D:/workspace/project/SpringBlade/doc/sql/blade/blade.mysql.all.create.sql:468)、[Notice.java](D:/workspace/project/SpringBlade/blade-service-api/blade-desk-api/src/main/java/org/springblade/desk/entity/Notice.java:39) | 实体只继承 BaseEntity，SQL 仍有 tenant_id；很多通用字段允许 NULL，`status/is_deleted` 也没有统一非空默认值 | 不能从 Java 继承单独推出租户与 DDL 行为；旧模板不宜原样照搬 |

所核对全量 SQL 未声明物理 `FOREIGN KEY` 或 `CHECK`；标签数据库设计明确沿用应用校验、行锁、租户条件与索引维护关系完整性，见 [设计 71 行](D:/workspace/project/SpringBlade/doc/database/DB-REQ-2026-002-tag-category-management.md:71)。这是一项本地实践，不是 MySQL 不能建立外键或 CHECK，也不意味着只有一个规范正确选择。

## 9. 可供主评估引用的结论

值得对齐的是一组配套约束：分类型基础字段、统一实体与写入路径、SQL 非空与默认值、租户复合唯一键、删除后的编码策略、显式并发控制、全量与升级脚本同步，以及与数据库设计一致的可验收规则。

应优先参考本地近期标签/提示词/模型配置的设计与实现。历史 SQL、框架可配置能力、实际部署能力不能混为同一层事实；基类字段也不能直接推导为“所有表完整九字段、所有写法自动填充、所有表乐观锁、所有创建部门自动参与数据权限”。

验证方式：只读检查本地 AGENTS、POM、业务实体、Mapper XML、全量/升级 SQL、精确 Maven sources.jar；读取 Git HEAD；检索默认插件与字段声明。未验证数据库现有数据质量、DDL 实际应用、Nacos 实际生效或真实运行时 SQL。
