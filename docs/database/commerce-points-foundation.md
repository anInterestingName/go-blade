# Commerce B 批次运行与持久化底座

> 本文为 B 批次历史记录。现行开关、权限和调用方式见[商城 RPC 说明](commerce-rpc.md)。

日期：2026-11-18。范围：[02](../../.scratch/commerce-points/issues/02-commerce-runtime.md)、[03](../../.scratch/commerce-points/issues/03-schema-and-migrations.md)。依据：[正式数据库设计](../../../Saber/doc/design/DB-REQ-2026-024-commerce-points.md)、[详细设计](../../../Saber/doc/design/DESIGN-REQ-2026-024-commerce-points.md)、[批次计划](../../.scratch/commerce-points/plan.md)。

## 本批能力与后续接口

新增 `services/commerce`，使用既有 config/database/snowflake/rpc/health/trace/metrics/lifecycle；14 个显式写模型只位于服务 internal。工作区和跨平台检查脚本已包含 Commerce，Proto 检查继续递归覆盖已有契约。普通公共 BaseEntity 尚未落地，本批不把它或 AuditPlugin 当作不可变字段、软删除、Raw/JOIN 隔离的自动保障。

B批次交付时未发布商城HTTP业务接口，35个Commerce RPC仍返回Unimplemented。随后04–10已装配实际领域业务，见[C批次实现与交接](commerce-points-c.md)；11继续负责Gateway/OpenAPI、System合并DataScope与目标用户授权，18负责部署交接。本文保留B批次的运行/迁移边界，当前能力以C批次说明补充。

## 最小运行

默认 `services/commerce/etc/commerce.yaml` 中 Enabled=false，Redis.Enabled=false、MQ.Enabled=false。启用需要显式经营租户、MySQL 数据库、RPC 监听、System 目标和持久证书。缺配置或初始化失败直接拒绝启动；服务不生成临时生产证书/卡密密钥，不回退到明文 RPC。雪花节点仍使用既有 InitAutoNode；无 Redis 时按既有本机指纹降级。

HTTP 只提供 `/healthz/live`、`/healthz/ready`、`/metrics`。就绪检查包含 MySQL Ping、14 张商城表存在性、System mTLS 健康 RPC；关闭 MQ/Redis 时不创建 Broker/Relay 或相关探针。启用 MQ 必须明确 redis/kafka 持久驱动，拒绝 auto/memory 降级；Redis 驱动还要求显式开启 Redis。Broker 初始化失败返回错误，Outbox 表缺失不自动建表。核心兑换不依赖消息队列。卡密持久 keyring/AAD/HMAC 由06实现，此时库存能力仍未开放。

MySQL DSN 在服务装配时统一 parseTime、UTC 和会话 `time_zone='+00:00'`，未配置连接超时时使用3秒。进程收到 SIGTERM/SIGINT 或上下文取消后依次摘流、停止监听并有界排空、停止 Relay、关闭 Broker、刷新追踪，最终释放 RPC 和数据库连接。

商城 RPC 强制 TLS1.3、客户端证书链和精确 URI SAN 白名单，默认调用者为 `spiffe://go-blade/gateway`。每次业务 RPC 还要求唯一、显式的租户和正整数用户 Metadata；经营租户必须匹配。System 实时核验账号状态、用户和租户，部门采用 System 返回值；不能以 Metadata 的 role_name=admin 放行。System 故障返回 Unavailable，账号失效返回 Unauthenticated。RequirePermission 只验证精确 action，不授予全部数据范围；11须实现完整 ResolveBusinessAccess。

System 新增可选 `RpcTLS`，Gateway 的 `Upstreams.SystemTLS` 可配置客户端凭据。启用会切换整个 System RPC 监听；连接该监听的所有客户端都需相应证书，完整部署切换由18负责。商城最小链路使用开启 mTLS 的 System；不得把旧的明文 System 地址直接当作受信入口。示例片段：

```yaml
# System 配置
RpcTLS:
  CAFile: /run/secrets/rpc-ca.pem
  CertFile: /run/secrets/system.pem
  KeyFile: /run/secrets/system.key
  AllowedURIs:
    - spiffe://go-blade/commerce
    - spiffe://go-blade/gateway
# Commerce 配置中的 TLS 和 SystemTLS 各提供对应服务证书；
# SystemTLS.ServerName 必须匹配 System 证书 DNS SAN，如 system.internal。
```

Gateway 默认 CommerceEnabled=false；未注册的 `/blade-commerce` 及其子路径统一返回 HTTP503/code503/success=false，并应用既有 CORS。开启开关不会使尚未实现的业务接口可用。11注册业务路由时必须将该开关加入已注册路由的守卫。

## 模型和访问边界

14 表分类、字段顺序、NULL、默认值、枚举、复合唯一键/外键、CHECK、索引与保留策略沿用正式数据库设计。所有新表 InnoDB/utf8mb4_bin，时间 DATETIME(3)，无自增；商品/SKU 编码区分大小写并永久占用。无历史 NULL 收紧、回填、默认管理员归属、生产积分或卡密导入。不可变表保留创建主体和时间，省略更新/删除位；账户、卡密和完成订单的 CHECK 禁止逻辑删除。新增迁移为 `000020_commerce_points_schema.up.sql`，000001–000019 未改写。

Store 绑定经营租户，只接受内部模型，验证上下文与实体租户一致；创建由服务端填写主键（或接受内部事务预分配雪花ID）、租户、创建/更新主体、UTC 毫秒时间和初始业务状态。账户初始积分必须为0，资产只接受 POINTS。目录读写显式要求 DataScope；缺范围拒绝，不自动视作全部。

目录更新采用列白名单和 lock_version CAS，不使用 Save；保留创建信息，写入实际修改人和时间，零值列不会被结构体更新规则忽略。普通目录删除更新 is_deleted，默认详情和更新排除已删除对象；关系存在时拒绝删除。父对象检查及删除竞争在同一事务内加行锁，商品/SKU 顺序保持先商品再SKU。跨服务用户/附件有效性由后续契约校验，数据库不依赖 System/Resource 私有表。

所有模型的普通 GORM Update/Save/Delete 钩子拒绝操作；事实、账户、卡密等没有通用改删入口。后续资产/库存领域必须使用专用条件写入及影响行数检查。Raw/Exec/Table 可绕过 ORM 钩子，必须在已授权事务内逐表明确租户、删除、范围、并发和元数据条件；不能把这些钩子描述成数据库用户级防篡改保障。

Store 的实际 Raw 关联检查、无模型 Table 目录更新与计数、结算 JOIN 都显式核对租户/删除状态和适用范围。关联检查拒绝已删除父对象，并检查 SKU/商品、批次/SKU、订单项/资料、扣款账户/买家、卡密/交付等关系。InTx 共享同一事务，不在事务内调用 RPC 或对象存储。

Store 所有 SQL 带 `database.WithSensitiveSQL`：SQL 日志和 Span 隐去语句及驱动错误原文，保留指标、状态和调用者的原始错误类型。唯一键错误可能含盲索引内容，后续业务必须分类后转换为安全 xerr，禁止直接记录/返回驱动错误。模型 JSON 排除密文及内容/参数摘要。

## 发布、重复执行和中断恢复

先备份现有迁移记录和结构，关闭 Commerce 入口，确保无新商城写入。MySQL 必须 >=8.0.16、严格模式；生产应用账号不得持有 DDL 权限。正式部署通过统一迁移 Job，业务进程不执行 AutoMigrate/DDL。从仓库根目录可独立运行同一个迁移命令：

```powershell
go run ./services/commerce/cmd/migrate
# BLADE_MIGRATION_DSN 由部署环境提供，不把密码放进命令参数。
```

该命令固定一个物理连接，以数据库名派生 GET_LOCK 串行化全库迁移，复用 pkg/migration 的版本/校验和。000020原字节摘要和14表的列序/类型/NULL/默认/精度/排序规则、索引、外键、CHECK/ENFORCED与引擎均有已验证清单。重复运行按已登记版本跳过DDL，随后再次核对14表。正式新库同样从版本化脚本初始化，不导入离线快照 `01_schema.sql` 来代替迁移。

MySQL DDL可能部分提交；正常命令遇到未登记的已有表会报错，不以 IF NOT EXISTS 掩盖中断。中断后保留原迁移和校验和，继续关闭入口，保存现场结构，再执行：

```powershell
go run ./services/commerce/cmd/migrate -recover-partial
```

恢复要求全部前置版本已正确登记；先检查所有已经存在的商城表。任一类型、精度、NULL、默认、索引、约束或排序规则漂移，立即拒绝，不继续补建。只有已有表全部一致时，按原依赖顺序创建缺表，完整核对14表后登记000020原校验和。已登记版本仍执行校验和及结构检查。恢复工具不删除表、不修改已有业务记录、不猜测迁移归属；漂移须审查来源并前向修复。此路径是可执行恢复流程，不承诺 MySQL 多条 DDL 整体回滚。更换 MySQL 版本时清单表达式格式可能导致保守拒绝，须重新审核验证，不跳过核对。

回退关闭 CommerceEnabled/Enabled 并回退代码，保留资产、账本、订单、成功请求、密文、密钥和权益。无降级删表或积分清零脚本。备份恢复及正式生产切换仍由18交接。

## 验证入口

```powershell
.\scripts\check.ps1 -Target commerce
# 在独立临时 MySQL 上设置 COMMERCE_TEST_MYSQL_DSN 后：
go test -tags=integration -v ./services/commerce/...
```

测试只创建随机 `blade_commerce_b_*` 新库并清理这些库。全量/历史000001–000020升级结构比较、重复/并发部署执行者、校验和篡改、三表中断/漂移拒绝/恢复、14模型创建、元数据刷新/保护、逻辑删除、Raw/Exec/Table/JOIN隔离、复合外键、唯一键/CHECK和并发CAS分别验证。SQLite只作行为快测，时间精度和MySQL约束不由SQLite代替。Linux测试子进程通过真实SIGTERM验证最小服务正常退出；Windows执行对应上下文取消测试。

实际命令、结果、历史迁移摘要和下一票接口见02/03的Comments与[本批证据目录](../../.scratch/commerce-points/evidence)。当前阶段不包含生产环境迁移、给现有用户发积分、完整兑换并发验收或正式页面验收。
