# Commerce C 批次业务与交接

> 2026-11-19 更新：本文保留 C 批次历史记录；强制 mTLS 已取消，当前配置与调用方式见[商城 RPC 说明](commerce-rpc.md)。

日期：2026-11-18。范围：[04–10 工单](../../.scratch/commerce-points/plan.md)。正式需求与14表设计沿用 A 批次；B 批次结构和恢复基线见[底座说明](commerce-points-foundation.md)。本文件记录实际实现与后续边界，不替代正式页面验收。

后续状态：11已由[D批次](commerce-points-d.md)接入生产后台实时授权、35条HTTP和安全审计；下文未接入11的描述保留为C交接时事实。

## 已实现的领域入口

| 工单 | 实现 | 核心保证 |
| --- | --- | --- |
| 04 | `internal/catalog` | 有界类目树、环检测、商品/SKU白名单编辑、CAS、上下架、逻辑删除、永久占码及买家可售目录 |
| 05 | `internal/asset` | 零账户只读、授权目标开户、增量调账、冻结、整笔手工冲正、不可变账本 |
| 06 | `internal/inventory`、`pkg/crypto` | 独立持久密钥、版本化AES-256-GCM/AAD、HMAC去重、整批预览/导入、掩码和库存条件变更 |
| 07 | `internal/order`、`settlement`、`fulfillment` | 请求、订单快照、积分、账本、结算、卡密/权益和交付在同一MySQL事务提交 |
| 08 | `internal/order` | 本人与后台分页/详情、按历史快照查询、本人重复取卡；普通后台详情没有明文材料 |
| 09 | `internal/entitlement`、Resource内部RPC | 不可变资料绑定、本人有效权益、独立60秒签名、用途冻结和通用附件旁路拒绝 |
| 10 | `internal/reconciliation` | REPEATABLE READ只读快照、窗口账本链/账户修订、订单结算、逐份卡密/权益核对；只报差异 |

35个Commerce RPC已装配实际领域实现。入口仍通过B批次强制mTLS、经营租户与System实时身份复核。后台还需要 `server.Policy.Authorize` 提供精确action、合并范围及有效目标用户部门；生产运行装配目前传nil，返回48217拒绝访问。测试中使用明确隔离的策略替身，不能把它当作已经实现System授权契约。11负责接入真实适配器。

本批不注册Commerce HTTP业务路由，不启用商城开关，不操作现有业务库或真实用户积分。11继续负责Gateway、OpenAPI、菜单、请求白名单和敏感审计。取卡/下载RPC已返回 `cache-control: no-store` 元数据，11必须在HTTP响应中设置同名头，并排除预览/导入正文及取货/下载响应的日志采集。

## 写入、修订与幂等

普通目录更新只写白名单列，保留创建归属，刷新真实修改人及UTC毫秒时间。商品名称、描述、类目、上下架变化在同事务推进有效SKU的 `sale_revision`；SKU编辑与FILE绑定也推进成交修订。`lock_version` 仍用于编辑CAS，账户 `state_revision` 只用于冻结，不制造记账修订空洞。TEXT描述同时限制20000字符及65535字节。

业务确认号为ASCII `[A-Za-z0-9_-]{16,64}`。成功请求永久按tenant/actor/operation/request_id唯一保存；摘要不符返回48211。兑换与导入先回放成功结果，再检查当前可售性或历史重复。失败事务不占号，网络丢失响应时继续原号重试。调账、冲正不提供绝对余额设置或账本编辑/删除入口。

核心事务采用READ COMMITTED，最多8秒，整个事务对MySQL 1213/1205最多尝试3次。锁序为请求唯一键 → 商品 → SKU → 账户 → 卡密ID升序；冲正锁账户后再锁原条目。库存与目录操作采用同样父级锁序。事务内部不进行Resource/System RPC、签名、邮件或MQ调用。关闭Redis/MQ不影响原子性。

手工调账用已验证目标部门开户；存量账户按开户所有者部门范围核验。余额变化和账本修订一同更新，非零delta、余额、乘法及版本检查int64边界，冻结账户不能记账。只有MANUAL原条目可整笔冲正，原条目保持不变，唯一约束阻止二次冲正。并发开户竞争后清空未提交主键再按唯一所有者重查，避免GORM隐式主键条件造成误报。

## 卡密与密钥

`CardActiveKeyVersion`、`CardKeys`、`CardHashKey` 从安全配置注入。密钥和盲索引密钥均为Base64编码的独立32字节值；没有默认生产密钥或临时回退。缺失密钥时库存就绪检查失败；部分配置或非法密钥拒绝启动。普通 `EncryptedString` 的历史行为保持兼容，新AAD原语只使用显式密钥。

AAD使用长度前缀绑定版本、tenant、product、SKU；每张卡有随机nonce和持久 `key_version`。解密同时验证AAD认证与对应HMAC索引。轮换必须保留旧加密密钥，盲索引密钥不得随加密轮换静默更换。本批没有自动重加密或丢钥恢复工具。

每批1–5000行，每行规范化后1–512字节。只去首尾SP/TAB/CR/LF，不改大小写或Unicode，拒绝非法UTF-8、内部控制字符、空值、批内重复和所有历史重复（包括已售/停用/已删除记录）。CSV解析复用excel/validator，接受UTF-8 BOM，文件上限3MiB；RPC仍提交contents数组。来源只接受业务标签，不接受路径或控制字符。

预览错误最多显示100条行号/固定提示并保留错误总数；没有前后缀或正文。预览HMAC不锁库存，确认重新校验后整批事务入库，分组写入避免5000次重复锁父对象。后台列表只有固定掩码，已售卡不能恢复可售或重新导入。上游参考出处继续保留在[来源清单](../third-party/zcard-next-commerce.md)，本批没有搬入上游运行框架或执行上游安装器。

## 私有资料与Resource保护

新增内部RPC：`RegisterCommerceAsset`、`SignCommerceAsset`、`ValidateCommerceCover`，没有公开HTTP映射。Resource只接受精确 `spiffe://go-blade/commerce` 的已验证证书、显式租户和正整数主体。签名还要求buyer与转发身份一致。配置 `RpcTLS` 会切换整个Resource监听，所有客户端必须一同切换凭据；当前普通部署不会自动启用。

`purpose` 为general、public_cover或commerce_private。封面与私有用途不可互换。私有注册核对同租户、未删除、启用、持久原存储、实际大小和内容SHA-256，冻结版本、用途与内容摘要；重复注册不改版本。绑定前先核对SKU父商品授权；Resource托管成功而Commerce CAS失败时，孤立托管资料仍保留且不可公开，允许同附件重试。

当前私有托管仅接受持久本地Provider；目录必须只由Resource受控内容路由提供访问，不能另挂静态文件服务。未能证明私有性的S3/MinIO及内存Provider明确拒绝注册/发布，不用配置声明冒充已验证私有性。远端私有桶的验证和签发支持需要另行实现、验收后开启。

通用GET签名、普通身份读取、旧通用签名、元数据列表、指定Key的PUT覆盖以及附件删除均不能绕过私有用途。删除与用途转换在同一行锁边界串行；事务内原存储查询复用同一连接，单连接池也不会自锁。原存储配置已有引用时继续遵守既有冻结规则。

Commerce下载只认本人完成订单、有效权益、对应交付与历史绑定，核验后在事务外签名。签名使用独立持久 `CommerceDownloadKey`（Base64 32字节），绑定tenant/Key/版本/内容摘要/到期时刻，固定60秒且不携带登录Token。读取时再验签和实际内容摘要。Resource故障、对象丢失或内容漂移返回安全可重试错误，保留权益，不再扣积分。已签发的链接是有效期内的持有者凭证，不能承诺即时撤销；将来启用S3时，原生预签名URL在到期前也必须按此边界验收。

## 迁移000021与发布恢复

原000001–000020不修改；000020 SHA-256仍为 `bd00e19afb8132b63ad695a2003048780ea83c573e2b00a011e416fbc3ca61d4`。新[000021](../../deploy/sql/migrations/000021_resource_commerce_private.up.sql)为blade_attach增加：

| 字段 | 类型/约束 | 历史处理 |
| --- | --- | --- |
| purpose | VARCHAR(32) NOT NULL DEFAULT general；三值CHECK | 全部保留general，不猜测私有归属 |
| resource_version | VARCHAR(64) NOT NULL DEFAULT空 | 托管后由服务端产生，历史不回填 |
| content_sha256 | CHAR(64) NOT NULL DEFAULT空 | 托管时读取真实对象计算 |

私有用途CHECK要求非空版本及64字符摘要；新增 `(tenant_id,purpose,is_deleted,id)` 索引。表明确使用InnoDB与utf8mb4_bin，附件Key和tenant匹配采用大小写敏感规则。迁移不收紧存量NULL列，不改已有记录的租户或对象字节。发布前核对旧大小写依赖及对象/租户实际拼写，不能自动推断或更正归属。

全量 `01_schema.sql` 同步三字段、CHECK和索引，并补齐原存储绑定字段/索引；附件update_time与历史增量路径保持应用显式更新，保留既有NULL兼容。真实MySQL比较完整列序、类型、NULL、默认值、精度、排序规则，并验证新增索引与CHECK。其他历史表的完整快照收敛不属于本批。

发布顺序：备份blade_attach和迁移记录 → 关闭Commerce及附件写入口、排空旧Resource → 单一部署执行者应用迁移 → 发布具备用途保护的Resource并配置mTLS/持久密钥 → 发布Commerce → 完成11/18验证后再开放入口。业务请求不执行DDL。

000021为单条MySQL 8原子ALTER，执行失败先核对是否仍为原结构，不删除列或业务数据。若DDL已成功而迁移登记失败，停止重跑：核对实际三字段/索引/CHECK/排序规则、全部历史校验和和原始000021 SHA-256；由部署执行者恢复迁移登记或从备份恢复后重跑，禁止凭“列已存在”猜测成功。B批次 `-recover-partial` 只恢复000020，不自动登记000021。

回滚先关闭Commerce入口并排空，保留账户、账本、库存、订单、权益和密钥。出现托管资料后必须保留Resource用途保护版本；直接回滚到忽略purpose的旧Resource会恢复通用附件旁路，不允许这样回退。若必须回退旧Resource，先完整封锁其内容、签名、列表和删除入口并另行制定恢复方案。不得DROP表或清零积分。

## 核对范围与工程验证

核对时间是UTC `[from,to)`，跨度最多31天。每次最多10000根对象、10000窗口账本、1000差异和8秒。为落实10号工单分页要求，在既有Proto编号后兼容追加 `cursor/page_size`、`next_cursor/scanned_roots`；旧请求默认仍扫描至多10000根对象。按账户ID再按订单ID稳定继续，游标绑定原窗口、账户过滤、租户和主体；每页重做授权并使用独立只读快照，不承诺跨页共享同一快照。

还有根对象时返回 `next_cursor` 与 `truncated=true`；无游标但truncated仍为true时，可能是窗口账本/差异超限或关联数据超出当前授权，需缩小账户/时间窗口或取得相应权限，不能把这种结果视为全量核对完成。账户基于窗口前最后一条记录核对连续修订、前后值及净额；历史窗口从同一快照扣除to之后的变动。订单核对真实账本引用与POINT单位，交付同时核对份序号、卡密占用和FILE权益。查询使用tenant/账户修订、订单买家/部门时间、卡密/交付唯一键索引，始终限制业务主体与授权范围，不扫描其他服务表，不自动修复。

实际命令、结果和日志汇总在[C批次证据](../../.scratch/commerce-points/evidence/batch-c-check.json)：全仓gofmt/vet/test、API测试、固定Proto工具链再生成、隔离MySQL全套及最终受影响模块复验。覆盖CARD/FILE每个事务步骤故障回滚、同号重试、16连接争抢最后积分/库存、并发开户/冲正、5000行导入、并发核对、mTLS提交响应丢失重试、私有资料旁路和本地真实对象读取/篡改/到期。只有合成数据；MySQL专用临时实例与随机新库均需在完成后清理。

Windows上的Linux SIGTERM专属用例明确跳过，B批次已有独立Linux实测；本批不把跳过写成再次通过。没有执行Saber正式页面业务验收。11、12–17、18、19按原依赖继续，不能把本批工程测试当作商城已上线。
