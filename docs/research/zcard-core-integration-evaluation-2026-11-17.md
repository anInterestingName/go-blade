# ZCard-Next 核心接入与 Saber 前端可行性评估

核对日期：2026-11-17。确定范围：**平台自营一家店，保留 go-blade 租户隔离**；商品为卡密、兑换码、数字资料。

本轮只交付源码核查和方案评估，没有修改业务代码、运行上游安装器、启动商城或验证真实支付。研究使用官方 `v1.2.116` 源码压缩包，只读解压到系统 TEMP；文中上游链接固定到同一提交。存在测试文件不等于本轮已执行通过。

## 1. 结论

**技术可行，建议采用“ZCard 业务核心按需迁入一个 Commerce 服务 + Saber 原生页面”。** 当前工程要求复用 `pkg/` 技术底座；因此正式方案应沿用 GORM、Blade 身份/租户/权限、Protobuf、Gateway 与统一响应。工作量集中在交易持久层、租户语义与身份适配，前端样式统一可沿现有组件完成。

必须区分两种“使用核心”：原生迁入主要保留上游业务规则、状态机、支付协议实现和测试思路；直接保留更多交易实现，需要把完整 Ent 内核放在独立引擎中维护。前者初期改造较多、长期架构统一；后者初期改动较少、长期增加部署与两套底座维护。不能承诺复用比例或未经拆分验证的交付天数。

**本评估推荐原生迁入，整体工作量为中高，适合先做一条完整交易链路验证。** 独立 Ent 引擎可作为过渡选项，但会增加独立部署和第二套底座维护。单店业务可以简化分销和多商户，不减少商品、订单、支付、库存与交付的租户边界。

## 2. 固定上游版本与许可

- 本次官方 Releases 标记 Latest 为 [`v1.2.116`](https://github.com/NovaWorks/zcard-next/releases/tag/v1.2.116)，对应提交 [`110a488dd9e5c89fbde622da91475ce3638967d2`](https://github.com/NovaWorks/zcard-next/commit/110a488dd9e5c89fbde622da91475ce3638967d2)。发布说明写 2026-11-06；界面时间显示存在时区差异，选型以 tag / commit 固定版本。
- 该版本 [`server/go.mod`](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/go.mod) 明确 Go 1.26.4、Kratos v3、Ent、Atlas、Wire、Asynq；实际并非 Gin / GORM。
- 主仓 [`LICENSE`](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/LICENSE) 为 MIT；迁入实质代码时保留原版权和许可声明。[`NOTICE`](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/NOTICE) 另列 soybean-admin 等来源，第三方依赖按各自许可证核对。
- 未验证第三方支付生产账号、邮件投递、用户目标部署或完整漏洞情况；上游发布说明中的测试成绩不能作为本工程的验收结果。

## 3. 核心源码实际边界

| 核查点 | 源码事实 | 对接入的影响 |
| --- | --- | --- |
| 下单编排 | `OrderUsecase` 持有 `*data.Data`，构造函数还注入库存、价格、优惠、积分、分站、风控、事件与卡密加密器；`CreateOrder` 直接查询/创建 Ent 商品、订单和子项。[S1] | 无法仅换一个 HTTP Handler 或仓储接口就获得原生 GORM 服务；下单持久化编排需要重做。 |
| 存储与事务 | `data.Data` 持有 `*ent.Client` / `*sql.DB`；`data.Tx` 将 `*ent.Tx` 放入 context，仓储经 `data.Client(ctx, d)` 加入同一事务。[S2] | Blade `*gorm.DB` 事务不能自动加入该 Ent context；同一业务流程混用两种事务会破坏原子性。 |
| 模块接口 | `inventory/port` 有 `Reserve/Release/BindOrder/MarkUsed`；`order/port` 有 `OrderLifecycle`；`payment/port` 有 `Provider/CallbackVerifier/Webhooker/Capturer/Refunder`。[S3] | 有可借用的边界词汇，实际订单与支付仓储仍与 Ent 耦合；这些不是已发布的独立 SDK。 |
| Go 包边界 | 模块和纯工具都放在上游 `server/internal/`，上游模块路径为 `github.com/NovaWorks/zcard-next/server`。[S0][S1] | 本工程不能跨项目直接 import 这些 internal 包。需要保留 fork 服务，或把选择的代码迁入本工程并调整依赖/归属。 |
| 库存预留 | `Reserve` 按商品、SKU、分站查询可用卡；MySQL/PG 使用 `FOR UPDATE SKIP LOCKED`，更新带状态条件并校验 affected rows；要求外部已有 `data.Tx`。[S4] | 防超卖思路可保留；迁入时重新证明事务覆盖、锁顺序、库存不足整单回滚和竞争行为，不能仅复制函数名。 |
| 支付边界 | provider 是按调用传配置的能力接口；支付尝试先在事务中持久化，再在事务外调用网关并保存结果；回调通过事务推进支付与订单。[S5] | 支付协议实现较适合按需保留；支付记录、凭据存储、幂等、回调定位和订单推进仍须接入本工程。 |
| 交付 | `FulfillOrder` 使用 Ent 事务、卡状态条件更新与交付记录；取货检查订单分站、所有者/访问凭证/查询密码，再读交付内容。[S6] | 应保留“支付成功与交付成功分离”、授权取卡与重复交付保护；本工程需改为 Blade 身份和租户。 |
| 事件 | `OutboxWriter` 使用 Ent context 事务，唯一 dedupe key；消费分发含事务与非事务两条路径。[S7] | 不能直接把 writer 替换为普通 MQ Publish。原生方案用 `pkg/mq.ExecuteInTx` 等本地事务发件箱重新连线。 |
| 后台装配 | `bootstrap.ProviderSet` 聚合大量业务模块；`cmd/zcard/main.go` 手工注入 order/payment 破环点和交付、分销等订阅。[S8] | 裁剪核心会涉及装配与依赖，不等于隐藏上游菜单。 |

以上依据选定提交的实际实现。源码中某些“规划/M1 交付”注释与实现进度不同，尤其不能据注释认定租户拦截器已落地。

## 4. 分站语义不能直接替代 Blade 租户

1. 上游 `tenancy.Context` 是 `SubsiteID uint64`，`0` 为主站；缺少上下文会返回主站。[S9] Blade 租户是既有 `tenant_id` 语义，不能把所有 Blade 租户都映射到 `0`。
2. HTTP 通过 Host 解析分站；无法解析或未验证域名回到主站。[S10] 受控接入应由可信网关确定租户，不能让用户自报 Host 或 subsite 决定归属。
3. `data/interceptor.go` 当前只有“预留”和接入计划注释，未实现自动 Ent 租户拦截器；部分查询显式加 `SubsiteID`。[S11] 不能据 `TenantMixin` 就推定所有查询和写入已统一隔离。
4. `schema/user.go` 明确顾客为全局表，没有 `subsite_id`，分站共享用户；另有独立 admin/user JWT realm。[S12] 这不等同于当前 Auth/System 的租户用户和 BladeClaims。

**原生方案**：商品、SKU、卡密、订单、支付、交付记录、导入批次、下载权益均按当前认证上下文的 `tenant_id` 保存/过滤。关联记录、唯一约束、幂等键和后台任务也携带租户；不开放请求体任意指定租户。只有一个经营主体时，也不从购物或回调链路移除租户条件。

**过渡引擎方案**：一个引擎实例固定绑定一个配置租户；网关逐次校验当前租户，其他租户拒绝，后台回调按本地已知支付记录找回固定归属。以后若多个 Blade 租户共用同一引擎，必须另做完整数据隔离改造，不能由本次单店验证外推。

账号建议优先复用现有认证。Commerce 可保存业务买家资料或既有用户引用，不再运行上游管理员登录/角色体系。若保留外部引擎，其 engine user ID 与 Blade user ID 需要显式映射，不能假设数值相同。

## 5. 加密、异步与定时任务的适配要点

- **卡密加密确有实现**：`CardCipher` 用 AES-256-GCM，AAD 绑定 `productID + subsiteID`，HMAC-SHA256 对明文作 keyed hash 去重。[S13] 迁入需把绑定语义改成当前 tenant / 商品身份；不宜直接换成无 AAD 的全局 `EncryptedString` 而丢失密文归属绑定。
- **密钥必须持久化**：上游启动代码在缺 key 时允许生成开发临时卡密密钥，并明确重启后历史卡密不可解。[S14] 正式 Commerce 使用受控、持久的配置密钥；可在 `pkg/crypto` 扩展通用 AAD/key 接口，业务绑定放在服务 internal。旧数据迁移需保留原密钥与原 AAD，再解密重加密。
- **消息一致性重新接线**：上游核心交付订阅标为 `Transactional: true`；普通非事务消费路径先记 processed 再调用业务，失败后记录仍存在。[S7][S8] 原生迁入不能把这种路径直接视为可可靠重试；支付与发件箱同事务，消费者副作用与幂等记录同事务或具备明确补偿。
- **支付通知保留原始协议**：网关须保留原始 body 与签名头供验签，按支付平台要求返回 ACK；不能套用普通 JSON 解码桥接或一律返回 Blade JSON。租户从可信渠道配置和本地订单/流水解析，不信任第三方回调自带的 `Blade-Tenant-Id`。[S5]
- **不能丢租户恢复**：上游事件信封有 `SubsiteID` 字段，但 relay 构造信封时未赋该字段，消费入口也未统一恢复租户。[S7] 迁入使用现有 MQ 租户透传，并验证后台任务和补偿路径，不依赖缺上下文时的主站默认值。
- **定时任务是进程内调度**：`bootstrap.NewCron` 注册订单超时、上游同步、通知、分销等；`platform/queue/cron.go` 用本进程计时和 running map。[S15] 原生首期只保留订单超时/必要补偿，复用 `pkg/job`，同时以数据库状态条件保证重入安全。
- **资料交付需额外权益层**：上游可将 url/code 作为加密直发内容，反复给已授权买家展示；这并不提供私有 OSS 下载权益。[S6] 若用户购买的是托管资料，应保存商品/订单权益，核对买家与退款状态后才调用 Resource 签发短期下载链接。

这些是与接入相关的局部源码结论，不是完整安全审计；没有把未执行的上游测试描述为通过。

## 6. 哪些保留、哪些重做

| 处理 | 首期内容 | 原因 |
| --- | --- | --- |
| 选择性保留/迁入 | 订单状态机、金额最小单位与计算规则；商品/SKU与交付模型；一种支付驱动的签名/验签/协议；卡密导入校验与查重思路；相关测试用例。[S3][S5][S16] | 能保留领域经验，减少重新发明交易规则。迁入后仍需按本工程接口/中文注释/错误码整理。 |
| 重做持久化与事务 | 商品、订单、支付、卡密、交付、批次仓储；锁/CAS、唯一约束、取消释放与补单；SQL迁移；事务发件箱。 | 这是成本最高且必须验证的部分。GORM 更换不是机械替换查询语法。 |
| 重接公共能力 | Auth/System 权限、Tenant、配置、HTTP 客户端、审计与脱敏、定时任务、资源存储、RPC/Tracing、错误码/响应/ID。 | 符合当前工程复用 `pkg/` 的要求；支付出站网络调用同时保留上游的验签、超时与 URL 约束。 |
| 暂缓 | 购物车、多币种、分站、代理分销、上下游拿货/供货、多商户、钱包充值/提现、积分/抽奖、Telegram运营、上游在线更新和订阅许可证模块。 | 首期以自营单店、单币种、一个支付渠道收敛；仍需审查构造函数与事件订阅，不能仅不展示页面。 |

上游 `order/biz.go` 状态白名单是纯逻辑，适合先迁入保留测试；真实 `data_create.go` 不是纯逻辑。[S1][S16] 部分退款/结算逻辑跨钱包、优惠和分销，首期即使不做运营模块，也要明确退款后的库存与资料权限行为。

## 7. 两条实施路径的成本与约束

| 维度 | 原生 GORM Commerce（推荐） | 独立 Ent 引擎（过渡可选） |
| --- | --- | --- |
| 核心代码保留 | 以业务规则、算法、支付驱动和测试为主；持久化编排重做。 | 保留原引擎实现，以 fork 形式增加受控 RPC 门面。 |
| 首期成本 | 较高：核心表/事务、权限/租户和回归均需做。 | 相对较低：保留 Ent/Atlas，但仍需账号映射、租户固定绑定和 API 适配。 |
| 现有规范 | 可遵守 GORM 插件、pkg复用、契约优先与统一部署。 | 增加独立部署、迁移/密钥/任务队列与升级维护，无法直接获得 Blade GORM 插件的保证。 |
| 事务边界 | 订单/库存/支付/交付在同一服务的本地 DB 中完成。 | 交易状态由引擎拥有；Go 只能透过API，不跨库修改引擎表，跨服务结果用事件同步。 |
| 租户 | 原生 `tenant_id`，各入口按当前工程约束。 | 单实例固定一个租户；共享多租户能力需要另行实现和验收。 |
| 升级 | 人工选择性合入上游规则/驱动修复，维护来源记录。 | 固定上游版本，维护 fork 差异；不能无审核自动更新，避免破坏适配。 |

不建议在一个下单事务里同时写 Blade GORM 表和上游 Ent 表，也不建议 Gateway 直接开放整套上游 admin API。买家调用和支付回调都要有明确、最小的契约边界。

建议落点为 `services/commerce/internal/`，领域模型和持久化留在服务内部；新增 `api/proto/commerce/v1` 与网关 `/blade-commerce/...` 契约，并同步 OpenAPI。管理查询继续复用 Gateway 泛型桥接；第三方支付通知单独保留原始协议。

```mermaid
flowchart LR
    A[Saber 商城管理] --> G[Gateway]
    B[同仓买家页面] --> G
    G -->|gRPC| C[Commerce：商品、订单、库存、支付、交付]
    C --> D[(MySQL：本地事务与发件箱)]
    C -->|gRPC| S[Auth / System：身份与权限]
    C -->|gRPC| R[Resource：私有资料]
    C -->|受治理 HTTP| P[支付渠道]
```

图中复用既有 Auth/System 的能力；买家认证走 Auth，Commerce 通过契约执行必要的身份/权限校验，不读取其他服务业务表。

## 8. Saber 前端与接口适配

当前 Saber 的样式基础是 `src/styles/theme/tokens.scss`，统一主色 `#1677ff`、明暗模式、间距与圆角；`src/views/system/param.vue` 使用 `page-container layout="workspace"`、`SearchPanel`、`ListPanel`、`FormDialog`、`DetailSection`、`FieldValue`。可以直接沿用其管理页模式。[本地主题](../../../Saber/src/styles/theme/tokens.scss)、[现有页面](../../../Saber/src/views/system/param.vue)

ZCard admin 使用 Naive UI / UnoCSS，消费者前台有自己的页面和样式；统一到 Saber 应保留业务行为、重做页面组件与样式绑定，不把第二套 UI 库加入 Saber。其纯业务金额包可以选择性迁入，登录客户端不能照搬 localStorage JWT，应改用现有 axios / session 流程。

- **管理端六类页面**：类目、商品/SKU、卡密批次与库存、订单/履约、支付渠道、经营概览。复杂下单/取卡界面不强行做成管理表格。
- **买家五类页面**：商品列表、商品详情/下单、收银台、我的订单、取卡/下载。首期放在同一 Saber 仓库的独立 layout/路由，共享 Tokens、表单控件与响应处理，暂不另起前端工程。
- **分页不能只改响应外壳**：ZCard 管理订单的 `cursor/limit/next_cursor` 与 Saber `usePagedList` 的 `current/pageSize/total` 不等价。原生服务提供 `IPage` 查询与总数；过渡方案需明确游标适配或专用分页UI，不伪造 total。[本地 usePagedList](../../../Saber/src/composables/usePagedList.ts)、[上游订单契约](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/api/admin/v1/order.proto)
- **标识与金额**：上游有 `uint64` ID；Blade 网关 VO 使用 `snowflake.ID` 以字符串 JSON 输出，前端类型保持 string，不能先转 JS number 再转回来。金额按最小货币单位计算，显示层格式化。
- **会话与公开浏览**：当前 `permission.ts` 多数路由先 EnsureSession。若开放游客浏览/购买，必须明确白名单和会话失败行为。首期建议登录购买以收敛账号与权益，但游客策略尚未由用户确认。[本地会话守卫](../../../Saber/src/permission.ts)

## 9. 最小验证顺序

1. 固定版本和来源声明，以单店、单币种、一个支付渠道、直接下单收敛；建议登录购买，游客策略仍待用户确认。
2. 迁入纯状态机/金额/支付协议测试；建 tenant-aware 表与订单/库存同事务闭环，先用模拟支付事实验证状态流转。
3. 接入 Saber 商品/SKU、卡密导入、订单列表与买家取卡页面；验证统一分页、string ID、权限与不泄漏卡密。
4. 加真实支付签名回调、事务发件箱与失败恢复；再补私有资料权益及短期下载。
5. 验收并发抢最后库存、重复下单/回调、支付与取消竞争、跨租户/跨买家取卡下载、退款后访问、进程重启后的密钥与任务恢复。

以上顺序用于控制验证范围，不代表已创建实施任务。决定原生迁入后再按核心事务与页面拆分；当前不需要先建设分站/多商户能力。

## 固定源码索引

- [S0：go.mod](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/go.mod)
- [S1：order/data_create.go](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/mods/order/data_create.go#L60)
- [S2：data/data.go（事务工作单元）](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/data/data.go#L45)
- [S3：inventory/port](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/mods/inventory/port/port.go)、[order/port](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/mods/order/port/port.go)、[payment/port](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/mods/payment/port/port.go)
- [S4：inventory/data_lock.go](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/mods/inventory/data_lock.go)
- [S5：payment/data_dispatch.go](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/mods/payment/data_dispatch.go)、[回调事务](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/mods/payment/data_channels.go#L729)、[HTTP回调与验签](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/mods/payment/data_service.go#L697)
- [S6：fulfillment/data_fulfill.go](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/mods/fulfillment/data_fulfill.go#L254)
- [S7：data/outbox.go](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/data/outbox.go)、[consumer.go](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/data/consumer.go#L98)、[relay.go](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/data/relay.go#L101)
- [S8：bootstrap/bootstrap.go](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/bootstrap/bootstrap.go)、[应用装配](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/cmd/zcard/main.go#L495)
- [S9：platform/tenancy/tenancy.go](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/platform/tenancy/tenancy.go)
- [S10：server/middleware.go](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/server/middleware.go#L77)
- [S11：data/interceptor.go](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/data/interceptor.go)
- [S12：schema/user.go](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/data/ent/schema/user.go)、[authn/jwt.go](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/platform/authn/jwt.go)
- [S13：inventory/biz.go](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/mods/inventory/biz.go#L33)、[platform/crypto](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/platform/crypto/crypto.go)
- [S14：bootstrap/security.go](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/bootstrap/security.go)
- [S15：bootstrap/queue.go](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/bootstrap/queue.go#L69)、[进程内Cron](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/platform/queue/cron.go)
- [S16：order/biz.go](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/mods/order/biz.go)、[已有库存测试](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/mods/inventory/inventory_test.go)、[已有授权取货测试](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/mods/fulfillment/data_access_token_test.go)
