# Commerce 支付充值契约

Commerce 持有商户、档位、充值和资金处理。买家通过 Gateway 登录态访问本人充值，运营通过 Gateway 和 System 实时校验租户、动作及数据范围。金额为人民币整数分，积分及余额沿用现有积分账本。HTTP 的 ID、金额、积分、版本和列表总数均为十进制字符串，日期为 UTC RFC 3339。 [架构决策](adr/0004-commerce-points-recharge.md) · [Proto](../api/proto/commerce/v1/payment.proto) · [OpenAPI](../api/openapi/commerce-payment.json)

## 商户与档位

- 租户拥有商户实例。`channel + merchant_ref + app_ref` 在租户内永久唯一。商户和应用标识均为必填的渠道侧标识，最多 128 个 ASCII 字母、数字、下划线或连字符。渠道及外部身份创建后固定，变更外部身份时创建新实例。停用保留历史引用。
- `(tenant_id, method)` 唯一。支付宝和微信分别绑定商户，通联可承接两种方式。保存时校验租户、渠道能力、凭据状态和配置版本。总开关走 `pkg/settings`，缺省关闭。新建配置版本为 1，请求用 `revision = "0"` 表示尚未创建，后续提交携带读取时的版本。档位价格、积分、排序或启停更新后递增版本。
- 凭据按商户版本追加保存，采用支付专用部署密钥与绑定租户、商户及版本的 AAD。凭据更新要锁定商户行并递增商户配置版本。主动查单和退款使用该商户当前有效凭据，依据渠道要求保留原版本验签材料。配置接口仅返回可公开的商户标识和是否已配置。凭据写入端点不得采集请求体进审计、日志或 Trace。

### 商户凭据与启用

先创建停用的商户，再提交一份完整凭据。保存凭据后重新读取商户修订，按修订启用商户并绑定支付方式。启用后，根据当前终端和商户签约能力返回支付选项。凭据替换与路由调整分别保存，进行中的订单使用原商户。

| 渠道 | `credential_fields` |
| --- | --- |
| 支付宝 | `private_key` 为应用私钥，`public_key` 为支付宝公钥。已签约手机网站支付时可将 `wap_enabled` 设为字符串 `"true"`，缺省关闭移动浏览器支付。 |
| 微信 | `private_key` 为商户私钥，`public_key` 为平台公钥，另填写 `merchant_serial`、`platform_serial`、`api_v3_key`。当前交互为桌面 Native 扫码。 |
| 通联 | `private_key` 为商户私钥，`public_key` 为渠道公钥，按签约产品填写可选 `org_id`。当前交互为桌面扫码。 |

在 Commerce 服务配置中支持两种互斥来源提供支付专用密钥环：配置中心内联 `PaymentKeyring`（`Active` + `Keys`），或指向仅服务身份可读部署文件的 `PaymentKeyringFile`（二者不得同时配置）。`Active` 为当前密钥 ID，`Keys` 为密钥 ID 至 32 字节独立随机值的标准 Base64 映射。高敏感生产环境优先通过部署 Secret 挂载 `PaymentKeyringFile`；密钥轮换时先向所有副本分发已有和新 ID，待所有副本可解密后再切换 `Active`。保留仍被凭据引用的旧 ID。无密钥环时买家充值关闭。更新内网 RPC 策略后，给 Commerce 客户端配置 System 的 `blade.rpc.system.manage-settings` scope，System 将该调用方的管理访问限制到充值开关。

## 充值、支付与退款状态

| 记录 | 状态和转换 |
| --- | --- |
| 支付单 | `CREATED → PENDING` 表示渠道已受理下单，`UNKNOWN` 表示请求结果有歧义，继续用原单号查单。验签或可信查单确认实收后写 `PAID`。确认关单或渠道确定未建单时写 `CLOSED`。与关单竞争的合法实收事实仍可从 `CLOSED` 转为 `PAID`。支付回跳和本地超时只触发读取或补查。 |
| 充值到账 | `UNPAID → PENDING → CREDITED`。写 `PAID` 时同事务安排到账任务。记账同事务更新积分账户、追加充值流水并标记 `CREDITED`。冻结、溢出和暂时错误保留 `PENDING` 及稳定原因。已收款待到账订单进入退款时锁为 `REFUND_HELD`，退款成功转 `CANCELLED`，明确失败回到 `PENDING`。已到账订单保持 `CREDITED`，通过退款状态和后续账本分录记录资金处置。 |
| 退款单 | 余额不足进入 `NEEDS_REVIEW`，获授权的运营以原退款请求重试，由同一笔退款继续处理。已占用等额积分或已锁定待到账订单后记 `PENDING`，提交后调用原渠道。渠道结果不明为 `UNKNOWN`，保持占用并用原退款单号查单。成功为 `SUCCEEDED`。确认失败时同事务释放占用并标记 `FAILED`，释放暂时不能完成时进入 `RESTORE_PENDING`。 |
| 对账差异 | `OPEN → RESOLVED`。差异按租户、商户、类型和渠道参考号去重，处理记录保存操作者和处理说明。无本地订单的渠道差异按商户所属租户查询。 |

充值保存买家、积分账户、档位名称、版本、金额及积分。支付保存原商户、渠道、凭据版本、支付方式、终端及稳定商户单号。支付、退款金额从不可变充值快照读取。支付关闭后的回调、配置改绑后的退款仍以历史支付单为准。退款数量由整笔充值确定。

## 幂等与账本

- 充值以 `(tenant_id, buyer_id, request_id)` 去重，将档位 ID、档位版本、支付方式和终端规范化后存 SHA-256。按原请求查询已有订单后再校验新单配置。同键异参返回冲突。每笔充值只有一笔支付单，同一商户交易号在原商户内唯一。
- 退款以 `(tenant_id, payment_id, request_id)` 去重，同键改理由返回冲突。渠道退款号在原商户内唯一。部分唯一索引保证每笔支付只有一笔尚未确认失败的退款。退款提交前锁充值订单及积分账户，再写占用及退款任务。到账任务也按充值订单、积分账户的顺序加锁。结果不明的渠道写操作先查单。
- `RECHARGE` 保存正向充值积分，`source_id` 为充值订单 ID。`REFUND_HOLD` 保存负向占用积分，`source_id` 为退款单 ID。`REFUND_RELEASE` 保存等额正向恢复，通过 `reversal_of_id` 指向同账户、同退款单的占用流水。三种新来源按租户、来源和来源 ID 唯一，同时复用账户修订号和原流水冲正唯一键。账本既有调账、兑换和冲正语义延续，充值相关流水通过专用退款动作处置。
- 收款确认时锁原支付单，核对签名、商户身份、原商户单号、交易号、金额和币种。`NotifyPayment` 仅允许指定 Gateway 服务身份调用。公开 HTTP 路径中商户 ID 用于定位待验签配置，渠道协议决定验签材料、应答格式和重试语义。先持久化收款事实，再按渠道协议确认通知。回调不记录原始请求或响应报文。

## PostgreSQL 000012 与发布

| 表 | 分类与保留 | 约束、索引和 NULL |
| --- | --- | --- |
| `blade_commerce_payment_merchant`、`blade_commerce_payment_binding`、`blade_commerce_recharge_package` | 租户配置。用启停管理历史引用，配置 ID 持续保留。 | 基础字段非空，状态 1 启用、2 停用，缺省停用；版本缺省 1。商户应用标识缺省空字符串。档位按租户、状态、排序及 ID 查询。 |
| `blade_commerce_payment_credential` | 加密凭据历史。由后续渠道验签和密钥轮换规则决定保留期限。 | 仅追加凭据版本与加密载荷，字段非空。支付单外键保留已引用版本。 |
| `blade_commerce_recharge_order` | 租户业务与成交快照。订单与账本保留以便追溯，状态字段按到账状态机变动。 | 余额账户、档位及关联流水使用租户复合外键。到账流水 ID、下次记账时间允许 NULL。买家和后台各有列表索引，待到账任务使用部分索引。 |
| `blade_commerce_payment_order`、`blade_commerce_payment_refund` | 技术状态与资金事实。保留原商户和渠道事实，供在途恢复、账单及审计查询。 | 稳定商户单号唯一。渠道交易号、退款号未取得时为 NULL。收款、退款时间及任务下次处理时间按状态允许 NULL。支付二维码或跳转数据成对记录，过期后清理。 |
| `blade_commerce_payment_discrepancy` | 租户对账记录。保留处理结果和关联资金事实。 | 外部差异未匹配本地支付时 `payment_id` 为 NULL。按租户、状态和更新时间索引。 |

新表时间列为 UTC 语义的 `timestamp(3) without time zone`，由服务写入。商户及渠道标识、租户键、状态和幂等键使用 PostgreSQL 的 `C` 排序规则，保持大小写敏感。新表无需历史回填。`000012` 扩展账本检查约束和来源唯一索引，保留旧列、旧数据及 000001–000011 的迁移校验和。应用还需校验同租户积分账户归买家所有，并显式对技术表 SQL 应用租户、身份和数据范围。

先备份并在隔离环境验证 000011 升级和空库，再由迁移账号执行 000012，按 Commerce 服务角色授予新表所需权限。迁移会锁账本表并扫描约束和索引，选择账本低峰期。000012 改变现有账本的结构摘要，旧版 Commerce 就绪检查会在迁移后失败。安排维护窗口，用同一发布版本衔接迁移、权限授予和 Commerce 替换，并确认新版本就绪后恢复网关流量。事务失败时修复原因后由迁移工具重试。入口开放前若需恢复旧版，使用迁移前备份并处理备份时间点之后的业务变动。资金通道启用后，关闭新单入口，保留已支付订单、账本、回调和补偿路径，通过向前修正恢复。 [迁移 SQL](../deploy/sql/postgresql/migrations/000012_commerce_payment_recharge.up.sql) · [部署迁移](database/postgresql-baseline.md)

网关已登记支付配置、本人收银台、运营查询、原路退款、对账及渠道通知。Saber 的「我的积分」显示本人充值，「订单管理」显示充值查询和退款，「账目核对」显示资金差异。 [线上 OpenAPI](../api/openapi/openapi.yaml) · [发布与验收](commerce-payment-recharge-rollout.md)

000013 将支付配置、买家充值、后台查询、退款和对账动作纳入角色授权树。运营按实际职责显式授予租户角色。支付设置挂在商城设置，买家入口挂在我的积分，退款与对账分别挂在订单管理和账目核对。 [权限迁移](../deploy/sql/postgresql/migrations/000013_commerce_payment_actions.up.sql)

000014 增加租户级支付地址、独立支付设置菜单和易支付 V1。新表 `blade_commerce_payment_address` 每租户最多一行，沿用基础元数据、雪花主键和乐观修订。源站及回跳字段均非空，回跳缺省空字符串，修订缺省 1。存量租户首次保存前读取部署地址，无需写入历史回填。商户表新增非空 `gateway_url`，历史商户保留缺省空字符串，易支付商户必须填写 HTTPS API 基地址。易支付商户按租户、PID 和规范化网关地址唯一，变更身份或网关时创建新商户实例。权限动作迁至独立菜单，已有支付动作授权角色获得菜单访问。迁移后按发布说明同步 Commerce、Gateway 和 Saber。 [支付设置迁移](../deploy/sql/postgresql/migrations/000014_commerce_payment_settings.up.sql) · [发布与验收](commerce-payment-recharge-rollout.md)

## PostgreSQL 000015 与 Payment UX v2

000015 落地 Payment UX v2 所需的自定义金额充值规则、档位运营角标、支付方式展示排序与自定义金额充值订单约束：

- **新表 `blade_commerce_custom_recharge_policy`**：每经营租户最多一行（`tenant_id` 唯一），字段按 `id → 核心业务字段 → tenant_id → 基础元数据` 排列，包含 `points_per_yuan`（`[1, 10_000_000]`）、`min_amount_fen`（`>= 100`）、`max_amount_fen`（`[min, 100_000_000]`）、`integer_yuan_only`、`apply_tier_bonus`、`quick_amounts_fen`（JSON 整数分数组，最多 6 项）及乐观锁 `revision`。未保存过时读取默认未启用视图（`revision="0"`）。
- **配置展示元数据与就绪度**：`blade_commerce_recharge_package` 新增 `badge varchar(32)`（去首尾空白、无控制字符、≤ 12 字 / 32 字节）；`blade_commerce_payment_binding` 新增 `sort integer >= 0`（`ListRechargeOptions` 与管理端均按 `sort ASC, method ASC` 排序）；`PaymentMerchant` 视图扩展非敏感只读元信息 `credential_version`（最新凭据版本，未配置为 `"0"`）与 `wap_enabled`（支付宝手机网站支付开关）。上线就绪度 `RECHARGE_PACKAGE` 在「至少启用 1 个推荐档位 **或** 开启自定义金额充值规则」时即判定就绪。
- **自定义金额纯整数计价与订单约束**：`blade_commerce_recharge_order` 新增 `pricing_mode`（`PACKAGE` / `CUSTOM`，默认 `PACKAGE`）、放宽 `package_id` 为可空、新增 `custom_policy_revision` 与 `bonus_points`，并由数据库 CHECK 保证 `PACKAGE` 与 `CUSTOM` 互斥不变式（`bonus_points >= 0 AND bonus_points < points`）。自定义下单采用 `math/big.Int` 纯整数算术计算基础积分与满额阶梯最高加赠比例（交叉乘法零浮点误差），并在事务内以 `FOR SHARE` 锁定自定义策略与已启用推荐档位，策略变更、档位加赠变化或 `expected_points` 漂移时统一返回 `CommerceSaleChanged (48206)`；后续回调确认、账本入账、原路退款与对账完全复用既有链路。
- **通道只读连通性诊断（`TestPaymentMerchant` / `POST /blade-commerce/payment/merchant/test`）**：仅限 `commerce:payment:settings:edit` 权限，按 `CREDENTIAL` → `GATEWAY`（公网 443 SSRF 隔离 TLS 握手）→ `WEBHOOK` → `PROTOCOL`（6 秒超时只读探针查单 `PROBE<snowflake>`，`PaymentNotFound` 视为加签/传输/验签全通）四段输出结构化诊断结果与延迟毫秒数，严格零资金交易且响应/日志均不泄露凭据明文。

[Payment UX v2 迁移](../deploy/sql/postgresql/migrations/000015_commerce_payment_ux_v2.up.sql) · [线上 OpenAPI](../api/openapi/openapi.yaml)

## PostgreSQL 000016 与统一商城设置中心入口合并

000016 仅合并前端菜单入口，严守“不合并后端 API、Protobuf、Gateway 路由、业务数据表与权限码”原则（`/blade-commerce/settings/*` 与 `/blade-commerce/payment/*`、`commerce:settings:*` 与 `commerce:payment:settings:*` 保持严格独立）：

- **动作父节点迁回与 `1408` 逻辑下线**：将 `1123598815738681401`（`commerce:payment:settings:view`）与 `1123598815738681402`（`commerce:payment:settings:edit`）的 `parent_id` 从 `1123598815738681408` 迁回唯一主菜单 `1123598815738681327`（`commerceSettings`，`/commerce/settings`）；删除 `blade_role_menu` 与 `blade_top_menu_setting` 中指向 `1123598815738681408` 的残留记录，并将 `1123598815738681408` 逻辑下线（`status = 0, is_deleted = 1`）。
- **存量角色最小权限补齐**：对 `blade_role_menu` 中持有 `1401`、`1402` 或 `1408` 且尚未持有 `1327` 的存量角色自动补齐 `1327` 菜单入口（使用新雪花基准区间 `1123598817738750000 + row_number()`），**绝不授予** `1123598815738681328` / `1329`（`commerce:settings:view/edit`）。
- **`GetUserRoutes` 可达性与前端入口收敛**：`SystemServer.GetUserRoutes` 对 `/commerce/settings` 路由同时认可 `commerce:settings:view` 与 `commerce:payment:settings:view` 放行，保证仅支付权限角色仍可通过统一「商城设置」进入支付配置（Saber 管理入口为 `/commerce/settings?section=payment-providers` / `payment-routing` / `payment-pricing` / `payment-webhooks`，旧路径 `/commerce/payment-settings` 由前端静默重定向至 `/commerce/settings?section=payment-providers`）。

[设置合并迁移](../deploy/sql/postgresql/migrations/000016_commerce_settings_merge.up.sql) · [权限菜单集成测试](../services/commerce/internal/schema/payment_postgres_integration_test.go)
