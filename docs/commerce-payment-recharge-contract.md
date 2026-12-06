# Commerce 支付充值契约

Commerce 持有商户、档位、充值、优惠码营销和资金处理。买家通过 Gateway 登录态访问本人充值与优惠码试算，运营通过 Gateway 和 System 实时校验租户、动作及数据范围。金额为人民币整数分，积分及余额沿用现有积分账本。HTTP 的 ID、金额、积分、版本和列表总数均为十进制字符串，日期为 UTC RFC 3339。 [架构决策](adr/0004-commerce-points-recharge.md) · [Payment Proto](../api/proto/commerce/v1/payment.proto) · [Promo Proto](../api/proto/commerce/v1/promo.proto) · [Settings Proto](../api/proto/settings/v1/settings.proto) · [OpenAPI](../api/openapi/openapi.yaml)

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
| 易支付 V1 (`EPAY`) | `merchant_key` 为 MD5 共享密钥（无控制字符与首尾空白，≤ 256 字节）；配合 `merchant_ref`（`pid`）与规范化公网 HTTPS `gateway_url`。支持桌面/移动收银、GET/POST 通知与按商户授权开启的 `act=refund` 退款。 |
| 易支付 V2 (`EPAY_V2`) | `private_key` 为商户 RSA 私钥（PKCS#1/PKCS#8 PEM ≥ 2048 位），`public_key` 为平台 RSA 公钥（SPKI PEM ≥ 2048 位）；配合 `merchant_ref`（`pid`）与规范化公网 HTTPS `gateway_url`。支持 `/api/pay/*` 下单、查单、关单（含降级）、GET/POST 通知、幂等退款与退款查询。 |

在 Commerce 服务配置中支持两种互斥来源提供支付专用密钥环：配置中心内联 `PaymentKeyring`（`Active` + `Keys`），或指向仅服务身份可读部署文件的 `PaymentKeyringFile`（二者不得同时配置）。`Active` 为当前密钥 ID，`Keys` 为密钥 ID 至 32 字节独立随机值的标准 Base64 映射。高敏感生产环境优先通过部署 Secret 挂载 `PaymentKeyringFile`；密钥轮换时先向所有副本分发已有和新 ID，待所有副本可解密后再切换 `Active`。保留仍被凭据引用的旧 ID。无密钥环时买家充值关闭。更新内网 RPC 策略后，给 Commerce 客户端配置 System 的 `blade.rpc.system.manage-settings` scope，System 将该调用方的管理访问限制到充值开关。

## 充值、支付与退款状态

| 记录 | 状态和转换 |
| --- | --- |
| 支付单 | `CREATED → PENDING` 表示渠道已受理下单，`UNKNOWN` 表示请求结果有歧义，继续用原单号查单。验签或可信查单确认实收后写 `PAID`。确认关单或渠道确定未建单时写 `CLOSED`。与关单竞争的合法实收事实仍可从 `CLOSED` 转为 `PAID`。支付回跳和本地超时只触发读取或补查。 |
| 充值到账 | `UNPAID → PENDING → CREDITED`。写 `PAID` 时同事务安排到账任务。记账同事务更新积分账户、追加充值流水并标记 `CREDITED`。冻结、溢出和暂时错误保留 `PENDING` 及稳定原因。已收款待到账订单进入退款时锁为 `REFUND_HELD`，退款成功转 `CANCELLED`，明确失败回到 `PENDING`。已到账订单保持 `CREDITED`，通过退款状态和后续账本分录记录资金处置。 |
| 退款单 | 买家自助申请进入 `PENDING_REVIEW`，可撤销为 `CANCELLED` 或被驳回为 `REJECTED`；运营直退遇余额不足进入 `NEEDS_REVIEW`，获授权运营可以原请求重试。已占用等额积分（`POINTS`）或锁定待到账订单（`CREDIT_PAUSE`）后记 `PENDING` 并调用原渠道。支持退查的渠道在结果不明时记 `UNKNOWN` 并以原退款单号查单；不支持退查的 `EPAY` V1 在出站前先行 CAS 置 `UNKNOWN(CHANNEL_SUBMITTED)`，异常或重启时仅调用只读 `act=order`，仍无法确认则转 `MANUAL_CONFIRM`（停止自动重试、保持占分，待运营核实后通过 `ResolveManualRefund` 人工结案）。成功为 `SUCCEEDED`，确认失败同事务释放占用（或经 `RESTORE_PENDING` 重试）并标记 `FAILED`。 |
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

## PostgreSQL 000019 与充值优惠码及营销活动（REQ-2026-041）

000019 在不侵入既有积分账本分录来源的前提下，引入租户级充值优惠活动、统一属性发码批次、单码配额与使用事实状态机，并将优惠资金快照接入充值主链路：

### 数据库迁移与权限种子

| 表 / 对象 | 分类与核心结构 | 约束、索引与历史兼容 |
| --- | --- | --- |
| `blade_commerce_promo_campaign` | 租户营销活动规则（`scene = 'RECHARGE'`、`benefit_type`、`apply_pricing_mode`、4 类玩法参数、`min_order_amount_fen`、`min_payable_fen`、`allow_stack_tier_bonus`、`allow_epay`、`total_quota`、`reserved_count`、`used_count`、`late_committed_count`、`per_user_limit`、`valid_from`/`valid_to`、`campaign_state`、`lock_version`）。 | 物理列严格按 `id → 核心业务字段 → tenant_id → 基础元数据` 排列。CHECK 约束覆盖 `min_payable_fen ∈ [1, 100000000]`、`valid_to > valid_from`、4 种玩法字段互斥有效与 `total_quota = 0 OR reserved_count + used_count <= total_quota`（`late_committed_count` 独立记账不入配额 CHECK）。 |
| `blade_commerce_promo_batch` | 统一属性发码批次（`create_mode` 为 `CUSTOM` 或 `GENERATED`、`source_name`、`code_prefix`、`code_count`、`request_id`、`batch_state`）。 | 复合外键指向活动 `(tenant_id, id)`；唯一键 `(tenant_id, campaign_id, request_id)` 保障发码幂等重放与同键异参 `48211` 拦截。 |
| `blade_commerce_promo_code` | 单码实例（`normalized_code COLLATE "C"`、`display_code`、`max_uses`、可空覆盖 `per_user_limit` 与 `expires_at`、`reserved_count`、`used_count`、`late_committed_count`、`code_state`）。 | 租户内 `(tenant_id, normalized_code)` 唯一；CHECK 保证 `max_uses = 0 OR reserved_count + used_count <= max_uses`；采用 `pkg/promocode` Crockford Base32 去混淆字符集（`23456789ABCDEFGHJKMNPQRSTVWXYZ`）生成与规范化。 |
| `blade_commerce_promo_usage` | 预占/核销/释放/迟到实收事实表（`scene`、`campaign_id`、`batch_id`、`code_id`、`user_id`、`biz_ref_type`、`biz_ref_id`、`state`、原价/减免/实付/优惠加赠快照、`benefit_snapshot_json`、`release_reason`、`reserved_at`、`committed_at`、`released_at`）。 | 唯一键 `(tenant_id, biz_ref_type, biz_ref_id)`；部分唯一索引 `uk_c_promo_usage_active_reserve ON (tenant_id, user_id, scene) WHERE state = 'RESERVED'` 保证单买家同场景最多 1 笔活跃预占；双向 CHECK 锁定 `COMMITTED/LATE_COMMITTED ↔ committed_at` 与 `RELEASED/LATE_COMMITTED ↔ released_at`。 |
| `blade_commerce_recharge_order`（扩展） | 新增 `original_amount_fen`（按历史 `amount_fen` 回填后再设 `NOT NULL`）、`discount_amount_fen`（默认 `0`）、`promo_bonus_points`（默认 `0`）、可空 `promo_usage_id` 与 `promo_code_snapshot`（`varchar(40) COLLATE "C"`）。 | `amount_fen` 始终保存渠道实付现金；CHECK 锁定 `original_amount_fen = amount_fen + discount_amount_fen` 与 `bonus_points + promo_bonus_points < points`；复合外键 `fk_c_recharge_order_promo_usage` 与唯一约束 `uq_c_recharge_order_promo_usage` 关联使用事实。 |
| `blade_menu`（权限种子） | 独立菜单 `1123598815738681420`（`promoCodes` / `/commerce/promo-codes` / `views/commerce/promo-codes`）及 4 个动作权限 `1123598815738681421`–`1424`。 | 精确动作码：`commerce:promo:view`、`commerce:promo:edit`、`commerce:promo:code:generate`、`commerce:promo:code:export`。System `ResolveBusinessAccess` 对该 4 项动作执行实时精确校验并返回整租户范围（`AllData = true`）。 |

### 运行时受管总开关与接口契约

- **总开关 `commerce.promo.recharge_enabled`**：声明于 `commercev1.PromoRechargeEnabled` 并注册至 System `DefaultSettingsRegistry()`，缺省 `false`，支持 `ReadCached` 与 `ReadAuthoritative` 两种读模式。
  - **管理端受管配置路由（`camelCase`、`Cache-Control: no-store`、`48302` 版本冲突透传）**：通过 `settings.proto` `permissions_override` 与 `runtime_settings.go` 提供专属路径 `GET /blade-commerce/promo/settings/list`（精确权限 `commerce:promo:view`）与 `POST /blade-commerce/promo/settings/item`（精确权限 `commerce:promo:edit`），严格限定单键 `commerce.promo.recharge_enabled`，避免与通用商城设置 `commerce:settings:*` 耦合。
  - **买家侧读取策略**：`ListRechargeOptions` 通过 `ReadCached` 读出 `RechargeOptions.promo_enabled`（故障时 fail-closed 返回 `false`）；`PreviewRechargePromo` 与带码 `CheckoutRecharge` 均执行 `ReadAuthoritative` 校验（关闭返回 `48222`，配置中心不可用返回 `48303`）。
- **`CommercePromoService`（12 个 RPC，`snake_case`、`REALTIME_RESOLVE`、`COMMERCE_FIXED`、`ErrorProfile_PAYMENT`、`omit_audit_payload: true`）**：
  - 统一内网 RPC 策略允许 `gateway` 以 `user` 委托身份经 `blade.rpc.commerce.access` 调用。
  - 活动管理：`GET /blade-commerce/promo/campaign/{list,detail}`、`POST /blade-commerce/promo/campaign/{submit,state}`（乐观锁 `lock_version`，`DRAFT → ACTIVE ↔ PAUSED → ENDED` 不可逆，已生码或核销后锁定玩法类型且总额不可低于 `reserved + used`）。
  - 统一发码、作废与导出：`POST /blade-commerce/promo/code/create`（`CUSTOM` / `GENERATED` 1–5000 共享 `source_name`、`max_uses`、可选覆盖 `per_user_limit`/`expires_at` 与幂等 `request_id`）、`GET /blade-commerce/promo/batch/list`、`POST /blade-commerce/promo/batch/revoke`、`GET /blade-commerce/promo/code/list`、`POST /blade-commerce/promo/code/revoke`、`GET /blade-commerce/promo/usage/list`。
  - **批次 CSV 流式导出（`GET /blade-commerce/promo/batch/export?batch_id=...`）**：仅白名单接受 `batch_id`（拒绝 URL 携带 Token 或多余参数），输出带 UTF-8 BOM 与公式注入转义（`=`, `+`, `-`, `@`, `\t`, `\r` 前缀保护）的 CSV 字节流，设置 `Content-Type: text/csv; charset=utf-8`、`Content-Disposition: attachment; filename="..."`、`Cache-Control: no-store`、`X-Content-Type-Options: nosniff`，审计不采集码正文。
  - **买家试算（`POST /blade-commerce/promo/preview`）**：网关命中独立限流组 `promo-preview` 并通过 `BeforeInvoke` 注入可信来源 `client_ip`（拒绝客户端伪造）；服务端叠加用户与 IP 突发频控及连续 5 次无效试错冷却（返回 `48227`）。
- **`CommercePaymentService` 扩展（至 000019 共 20 个 RPC；000020 扩至 26 个；000021 扩至 27 个）**：
  - `POST /blade-commerce/me/recharge/checkout`：新增可选 `promo_code` 与 `expected_amount_fen`。带码下单强制要求同时提供 `expected_amount_fen` 与 `expected_points`（无论 `PACKAGE` 或 `CUSTOM` 模式），并将规范化 `promo_code`、预期金额与预期积分纳入 `request_hash`（`SHA-256`）；无码时禁止传递 `expected_amount_fen`。`RechargeOrder` 响应补全 `original_amount_fen`、`discount_amount_fen`、`promo_bonus_points` 与 `promo_code`。
  - `POST /blade-commerce/me/recharge/cancel`（`CancelMyRecharge`，请求体 `{"recharge_id":"..."}`）：买家主动取消本人未支付充值单并立即释放优惠码预占。

### 充值优惠码专用业务错误码

网关 `ErrorProfile_PAYMENT` 与 `commerceSafeError` 透传 `48222`–`48227` 标准化中英文错误提示，不泄露底层细节：

| 错误码 | 常量名 | 语义与典型触发场景 |
| --- | --- | --- |
| `48222` | `CommercePromoUnavailable` | `commerce.promo.recharge_enabled` 受管开关关闭。 |
| `48223` | `CommercePromoInvalid` | 模糊化无效码响应（码不存在、格式非法、未开始、已过期、批次/码已作废或活动非 `ACTIVE`）。 |
| `48224` | `CommercePromoIneligible` | 不满足门槛、适用模式、`allow_epay` 限制（经 `channel.IsEpay` 同时管控 `EPAY` 与 `EPAY_V2`），或现金类优惠触发零优惠防呆（`original_amount_fen <= min_payable_fen`）。 |
| `48225` | `CommercePromoExhausted` | 活动总额度、单码可用次数或单用户限用次数已耗尽。 |
| `48226` | `CommercePromoReserveLimit` | 当前买家已存在一笔未支付的活跃优惠码预占订单（命中活跃预占校验或 `uk_c_promo_usage_active_reserve`）。 |
| `48227` | `CommercePromoRateLimited` | 优惠码试算触发用户/IP 突发限流或连续无效试错冷却窗口。 |

### 三步计价、固定锁序、超时释放与迟到实收状态机

- **纯整数三步试算（`math/big.Int`，零浮点误差）**：
  1. **Step 1（资格与零优惠防呆）**：权威校验开关、规范化查码与状态模糊化（`48223`）；优先检查当前买家活跃预占（`48226`），再校门槛/模式/渠道（`48224`）与配额/单人限次（`48225`）；对 `CASH_OFF` / `CASH_DISCOUNT` 拦截 `original_amount_fen <= min_payable_fen`（`48224`）防止无效耗码。
  2. **Step 2（名义优惠与阶梯加赠叠加）**：按活动 `allow_stack_tier_bonus` 决定是否保留自定义充值阶梯加赠积分，精确计算立减、折扣（含 `max_discount_fen` 封顶）、固定赠积分或比例赠积分（含 `max_bonus_points` 封顶），并校最终积分上限 `10_000_000_000_000_000`。
  3. **Step 3（最低实付自动封底）**：现金减免超过 `original_amount_fen - min_payable_fen` 时截断并置 `capped_by_min_payable = true`，保证 `payable_amount_fen >= min_payable_fen >= 1`。
- **严格固定加锁顺序（杜绝跨事务死锁）**：
  - **下单事务（Lock Order A）**：`blade_commerce_asset_account → blade_commerce_promo_campaign → blade_commerce_promo_code → blade_commerce_recharge_package / blade_commerce_custom_recharge_policy`。在解析支付路由后复核 `allow_epay` 与试算结果；若权威 `payable_amount_fen` 或 `final_points` 偏离买家预期值，立即返回 `CommerceSaleChanged (48206)`（绝不静默按原价建单）；条件原子递增活动与码 `reserved_count` 并写入 `RESERVED` 使用事实，按实付 `payable_amount_fen` 向支付渠道建单。
  - **取消 / 关单 / 收款确认事务（Lock Order B）**：`blade_commerce_recharge_order → blade_commerce_payment_order → blade_commerce_promo_usage → blade_commerce_promo_campaign → blade_commerce_promo_code`。
- **释放补偿、迟到实收无条件入账与整笔退款语义**：
  - **买家主动取消（`CancelMyRecharge`）**：事务外先调渠道 `QueryPayment`；若渠道已实收则立即走 `confirmPaid` 核销入账并返回 `48205`；非 `EPAY` V1 渠道（含 `EPAY_V2`）调用 `ClosePayment`，确认关单后在本地事务置 `payment_order = CLOSED`、`credit_state = CANCELLED`，并释放预占为 `RELEASED (BUYER_CANCELLED)` 扣减 `reserved_count`（若 `EPAY_V2` 网关不支持关单降级返回 `PaymentPending`，则按 `48205` 冲突提示并交由超时兜底）。
  - **后台超时释放（`worker`）**：支持关单的渠道（支付宝/微信/通联及开放 `/api/pay/close` 的 `EPAY_V2`）确认关单时同事务释放为 `RELEASED (PAYMENT_CLOSED)`；`EPAY` V1 无关单接口及不支持 `/api/pay/close` 的 `EPAY_V2`（经 `channel.IsEpay` 统一兜底）在订单创建满 **30 分钟** 仍未实收时于局部事务释放为 `RELEASED (EPAY_TIMEOUT)` 并扣减 `reserved_count`，支付单仍维持既有低频补查计划与 7 天核对窗口。
  - **收款确认与迟到实收兜底（`confirmPaid`）**：正常实收将 `RESERVED → COMMITTED`（`reserved_count - 1, used_count + 1`）；若原预占已 `RELEASED`（无论是 `EPAY_TIMEOUT`、`BUYER_CANCELLED` 还是 `PAYMENT_CLOSED`）后仍收到合法实收事实，**绝不阻断资金与积分入账**——允许 `credit_state IN ('UNPAID', 'CANCELLED') → 'PENDING'` 无条件安排全额积分入账，同时将使用事实推进至 `LATE_COMMITTED`（保留 `released_at` 与 `release_reason`、补写 `committed_at`、递增独立 `late_committed_count` 并输出结构化告警日志供运营核账）。
  - **整笔原路退款**：沿用实付 `amount_fen` 原路退现金，占用并回收包含阶梯加赠与优惠码加赠在内的全额 `points`，**不退回优惠码使用次数**（`COMMITTED` 与 `used_count` 保持不变）。

```mermaid
stateDiagram-v2
    [*] --> RESERVED: 下单事务原子预占
    RESERVED --> COMMITTED: 正常实收确认
    RESERVED --> RELEASED: 买家取消 / 常规关单 / 易支付30分钟超时
    RELEASED --> LATE_COMMITTED: 释放后迟到实收（无条件入账 + 独立告警计数）
    COMMITTED --> [*]
    LATE_COMMITTED --> [*]
```

[优惠码迁移 SQL](../deploy/sql/postgresql/migrations/000019_commerce_recharge_promo.up.sql) · [Promo Proto](../api/proto/commerce/v1/promo.proto) · [Settings Proto](../api/proto/settings/v1/settings.proto) · [全链路集成测试](../services/commerce/internal/payment/recharge/promo_postgres_test.go) · [线上 OpenAPI](../api/openapi/openapi.yaml)

## PostgreSQL 000021 与易支付 V1 退款完善及易支付 V2（REQ-2026-043）

000021 在 000020（商户退款开关、退款审核队列与 `blade_desk_inbox` 定向收件箱）基线上，完善易支付 V1（`EPAY`）防重发退款与人工核实结案闭环，并完整接入彩虹易支付标准 V2（`EPAY_V2`）通道：

### 数据库约束与零 Desk 迁移设计

- **`blade_commerce_payment_merchant`**：`blade_commerce_payment_merchant_channel_check` 纳入 `EPAY_V2`；`blade_commerce_payment_merchant_gateway_check` 扩展为 `(channel IN ('EPAY', 'EPAY_V2')) = (gateway_url <> '')`；`ck_c_payment_merchant_refund_policy` 调整为 `CHECK (NOT allow_user_refund OR allow_refund)`，解除对 `EPAY` 商户退款开关的硬禁用（全渠道存量与新建默认保持 `allow_refund = false, allow_user_refund = false`）。
- **`blade_commerce_payment_binding` & `blade_commerce_payment_order`**：渠道 CHECK 约束纳入 `EPAY_V2`（可绑定 `ALIPAY` / `WECHAT`）；`blade_commerce_payment_credential`、`blade_commerce_payment_discrepancy` 与 `000017` 身份锁定触发器通过复合外键自动兼容 `EPAY_V2`。
- **`blade_commerce_payment_refund`**：新增 `manual_resolved_by bigint NULL`、`manual_resolved_at timestamp(3) without time zone NULL`、`manual_resolution_note varchar(500) NOT NULL DEFAULT ''`；`ck_c_payment_refund_state` 扩展为 10 态（纳入 `MANUAL_CONFIRM`）；新增 `ck_c_payment_refund_manual_confirm`（进入 `MANUAL_CONFIRM` 时必须 `next_check_at IS NULL AND hold_mode IN ('POINTS', 'CREDIT_PAUSE')`）、`ck_c_payment_refund_manual_resolve`（三审计字段必须同时为空或同时非空，且仅允许在 `SUCCEEDED`/`FAILED` 终态存在）及局部索引 `ix_c_payment_refund_manual_confirm`（`WHERE state = 'MANUAL_CONFIRM'`）。既有 `uq_c_payment_refund_active` 自动将 `MANUAL_CONFIRM` 视为活跃单防止重复建单，`ix_c_payment_refund_check` 自动排除 `MANUAL_CONFIRM` 防止后台继续轮询。
- **零 Desk 迁移通知隔离**：人工核实待办与结案通知直接复用 `blade_desk_inbox` 的 `PAYMENT_REFUND_PENDING` / `PAYMENT_REFUND_RESULT` 事件类型，采用独立 `biz_type = 'PAYMENT_REFUND_MANUAL'`，在 `uq_desk_inbox_idempotent` 上与初审通知（`PAYMENT_REFUND`）天然隔离。

### V1 At-Most-Once 防重发屏障与 `ResolveManualRefund` 契约

- **防重发屏障（`refund_worker.go`）**：对 `!channel.SupportsRefundQuery(order.Channel)`（即 `EPAY` V1）且 `state = 'PENDING'` 的任务，Worker **必须在调用 `POST /api.php?act=refund` 之前**原子执行 `UPDATE ... SET state = 'UNKNOWN', failure_code = 'CHANNEL_SUBMITTED' WHERE id = ? AND state = 'PENDING' AND next_check_at = ?`（`RowsAffected != 1` 立即中止）。后续仅允许发出 1 次 `act=refund`；遇到 `ErrUnknown` 或崩溃重启认领到 `UNKNOWN` 时**绝不再调用 `adapter.Refund`**，仅调用只读 `adapter.QueryPayment` 核验（识别 `HasRefund = true` 且单号/商户/金额匹配即自动 `completeRefund`）。无法确认已退时 CAS 推进至 `MANUAL_CONFIRM`（`failure_code = 'EPAY_MANUAL_CONFIRM_REQUIRED'`, `next_check_at = NULL`, `revision + 1`），保持 `POINTS`/`CREDIT_PAUSE` 占分，推送 `PAYMENT_REFUND_MANUAL` 待办给具备 `commerce:payment:refund` 权限的订阅运营（含 24 小时补偿扫描），并在滞留 1 小时后由 `reconcile.flagStalled` 记 `REFUND_STALLED` 提示关注。
- **人工核实结案（`POST /blade-commerce/payment/refund/manual-resolve` / `ResolveManualRefund`）**：
  - `JSON_STRICT` 请求体：`id`（必填雪花串）、`revision`（必填版本串）、`outcome`（`CONFIRMED_SUCCEEDED` 或 `CONFIRMED_FAILED`）、`note`（必填 1~500 字核实说明）、`channel_refund_no`（可选，仅 `CONFIRMED_SUCCEEDED` 允许非空，≤128 字符且无控制字符）；`PROTO_JSON`（`SNAKE_CASE`、`no_store`、`omit_audit_payload`）返回含 `manual_resolved_by/at/note` 的 `RechargeRefund`。
  - 权限与锁序：精确校验 `commerce:payment:refund` + `REALTIME_RESOLVE` + `DataScope`；事务内严格遵循 `recharge_order → asset_account → payment_refund` 全局防死锁锁序，校验 `state = 'MANUAL_CONFIRM' AND revision = ?`，并发或状态冲突统一返回 `CommerceRefundAlreadyHandled (48232)`。
  - 终态落账与通知：`CONFIRMED_SUCCEEDED` 写入终态、审计字段与可选流水号，若为 `CREDIT_PAUSE` 同步置 `credit_state = 'CANCELLED'`；`CONFIRMED_FAILED` 对 `POINTS` 模式调用 `asset.ReleaseRechargeRefund` 写入 `REFUND_RELEASE` 释放占分，对 `CREDIT_PAUSE` 恢复 `credit_state = 'PENDING'`。事务提交后先 `ResolveInboxByBiz('PAYMENT_REFUND_MANUAL')` 消除全员待核实红点，再向买家发送 `biz_type = 'PAYMENT_REFUND_MANUAL'` 最终结果通知。
- **视图隔离与全链路协同**：买家侧 `UserRefundTicket` 将 `MANUAL_CONFIRM` 脱敏映射为 `PENDING`（通用“审核通过，退款处理中”），不泄露内部异常；后台 `RefundReviewList` 同步统计 `manual_confirm_count`。网关 `/blade-commerce/payment/notify/EPAY_V2/{merchant_id}` 开放 GET/POST 匿名透传（其余非易支付渠道 GET 保持 404）；`reconcile` 纳入 `EPAY_V2` 逐笔收款与退款核对并跳过 `!SupportsRefundQuery` 的 `reconcileRefundFacts` 消除 V1 虚警；`promo/pricing.go` 通过 `channel.IsEpay` 使 `allow_epay` 统一管控 `EPAY` 与 `EPAY_V2`。

[000021 迁移 SQL](../deploy/sql/postgresql/migrations/000021_commerce_epay_v1_refund_and_v2.up.sql) · [Payment Proto](../api/proto/commerce/v1/payment.proto) · [渠道协议说明](../services/commerce/internal/payment/channel/README.md) · [发布与验收](commerce-payment-recharge-rollout.md)
