# 商城通用履约契约

买家继续通过 `POST /blade-commerce/shop/redeem` 调用 `CommerceService.Redeem`。请求仍使用 SKU、数量、销售修订、结算方式和请求 ID，沿用 `commerce:shop:redeem` 权限。商城从 SKU 解析成交积分和交付方式，并优先回放同一买家的成功请求。卡密与资料在商城本地交付，业务服务通过 [履约 Protobuf](../api/proto/fulfillment/v1/fulfillment.proto) 交付。

VPN SKU 在买家目录中带有 `vpn_purchase_preview`。拥有 `commerce:shop:redeem` 权限的买家可通过 `GET /blade-commerce/shop/preview?sku_id=...` 读取一期所需积分、当前销售修订、成交版本及本人购买资格。预览只读。开通从实际开通时刻起算。同商品且同套餐的直接续期返回原服务到期时间和延长目标。仍在排期的旧续期保留原预约时段。

允许购买时，预览返回 `confirmation`。直接续期必须原样提交该确认值。商城先回放成功请求，再在积分写事务外通过获授权的履约 RPC 复核买家和确认条件。条件变化返回 `48206`，与现有周期冲突返回 `48219`，资格暂不可核实返回 `48201`。积分写事务校验锁定的商品、SKU、价格及权益绑定并持久化原履约 ID。VPN 的 `product_id` 和 `purchase_terms` 存入履约任务 `display_json`。旧任务缺省商品 ID 时沿用原约定。直接续期只在 VPN 确认面板后返回 `renewed_expires_at`，本人订单显示 `RENEWED`。 [直接续期发布与恢复](database/vpn-direct-renewal.md)

## 交付方与权益版本

- 交付方标识由受信部署配置分配，约定用小写字母开头，后续可包含小写字母、数字和连字符，长度至多 32。商城以此查找固定内网目标和可用租户。已成交的引用继续指向原交付方，停售与履约查询独立控制。
- 权益版本引用在交付方及租户内唯一且永久绑定同一份已发布权益，可采用 1 至 128 个 ASCII 字母、数字、下划线和连字符。权益内容变化应发布新引用。目录可售条件可以独立变化。
- `ListEntitlementVersions` 按交付方定义的稳定顺序返回可绑定版本。空集合成功返回，总数为零。`GetEntitlementVersion` 按引用核验新开通资格，缺省用途兼容旧客户端。草稿绑定用途由 GetDraftEntitlementVersion 发起，继续核验租户和版本/面板资格。未找到或其他租户的版本返回 `NotFound`，已发布但当前无法新开通返回 `FailedPrecondition`。
- 标题、展示项及最大单次数量由交付方提供。标题为 1 至 200 字符，展示项最多 12 个，每项标签 1 至 40 字符、值 1 至 200 字符。均使用纯文本，不包含秘密、链接凭据或 HTML。VPN 可以提供「期限」「流量」，会员可以提供「等级」「有效期」，商城按返回顺序渲染相同结构。
- 成交时保存 SKU 的交付方、版本、展示快照及实际积分。交付方按成交版本解释权益。VPN 的期限、流量、候选面板和订阅数据由 VPN 服务管理。

## 调用身份

交付方验证 Commerce 的服务凭证、对这组履约方法的授权以及允许访问的租户。租户从经过授权的 RPC 上下文读取。入口验证租户声明与受信授权一致，拒绝缺失或不一致的声明。转发的买家 Claims 及任意请求头本身都不足以证明服务身份。商务写入前，交付方核验买家属于该租户，查询条件同时包含租户、履约 ID 和买家。声明缺失或凭证无效使用 `Unauthenticated`，权限或租户不符使用 `PermissionDenied`。契约保持为内网 RPC，网关只暴露商城授权后的选品与订单查询。

## 持久化和结果核对

商城在结算事务内写入同一份成交快照和持久任务。事务提交后，任务用固定的履约 ID 调用 `SubmitFulfillment`。订单、买家和履约 ID 使用规范十进制雪花字符串。交付方以租户和履约 ID 建立唯一约束，持久记录完整请求语义并先执行回放。相同订单、买家、版本、数量重投返回原记录的当前结果，异参返回 `AlreadyExists`。检查停售和当前业务条件在回放之后执行。

| 结果 | 调用方行为 |
| --- | --- |
| `PROCESSING` | 按固定履约 ID 查询已受理任务。 |
| `UNCERTAIN` | 维持待核实，继续回查。 |
| `DELIVERED` | 记录已交付。可附交付资源的非敏感标识。 |
| `NOT_DELIVERED` | 记录带稳定原因码的终态，作为补偿核对输入。 |
| `DeadlineExceeded`、`Unavailable`、取消或其他无可信结果的传输错误 | 保持待核实。重试查询，查询无记录时可用原参数原 ID 重投。 |
| `NotFound`（结果查询） | 调用方未观察到此记录。可能仍有并发提交，保持原履约 ID。 |
| `AlreadyExists`、`InvalidArgument`、鉴权错误 | 保留原任务供排查。该错误本身不证明未交付。 |

交付方遇到确定无法履约且无副作用的业务失败时，先持久化 `NOT_DELIVERED`，再返回该结果。暂时不可用时保留待处理或待核实结果，也可以返回相应 gRPC 错误，供商城持续回查。两种终态一经确认保持稳定。积分补偿沿用 [订阅规则](../.scratch/vpn/issues/06-subscription-policy.md) 和 [核对与补偿工单](../.scratch/vpn/issues/12-fulfillment-reconciliation.md)。

## 确认未交付时原路退还积分

商城保存可信交付方的 `NOT_DELIVERED` 后，通过同一后台任务读取原结算与兑换扣款，按原金额退回买家积分账户。新增账本流水使用 `REVERSAL`，`source_id` 为履约 ID，`reversal_of_id` 指向原扣款，记账主体为系统 `0`。余额、修订、流水和退款任务结案在同一事务提交。账户冻结或记账失败时保留任务重试。

订单的 `settlement_status` 使用 `SETTLED`、`REFUND_PENDING` 和 `REFUNDED`。商城从原扣款关联的退款流水确认已到账状态。订单详情及列表保留原成交积分与履约结论，买家可在「我的积分」查看退款流水。

PostgreSQL `000005` 仅为历史上有明确未交付原因、没有交付资源及对应退款流水的订单设置 UTC 毫秒级 `next_attempt`，沿用该列的 NULL、默认值和索引约束。停掉旧 Commerce 实例后应用迁移，再启动新版。旧 Worker 会按旧规则结束重新排队的任务。若回退应用，保留已入账流水，恢复新版后按迁移中的查询重新排队未退完的历史任务。手工账本发放没有履约关联，发布前需按履约 ID 核对曾线下补发的订单。迁移事务失败时可重试。

## Go 交付方接入

1. 在服务的 `internal/` 实现 `fulfillment.v1.FulfillmentServiceServer`。目录按租户查询可开通的已发布版本。提交先按租户和固定履约 ID 回放持久结果，再核验买家、业务权限、版本和数量。
2. 将履约契约注册在服务主 gRPC 入口，并在部署权限文件声明机器调用方、受众和方法 scope。VPN 注册为 `service-vpn`，Commerce 取得 `blade.rpc.vpn.fulfillment` 后调用。 [RPC 权限清单](../deploy/rpc/policies.json)
3. 调用方复用 `fulfillment.DialOAuth`。订单提交后发起履约，回查返回 `NotFound` 时使用原成交快照和固定的履约 ID 重投。传输异常或未知结果继续核实。确定未交付使用 1 至 64 个 ASCII 字母、数字或下划线组成的原因码。
4. 使用 `contracttest.Run(t, fixture)` 验证同租户不同买家、其他租户、重复提交和服务重启回查。 [VPN PostgreSQL 夹具](../services/vpn/internal/server/postgres_integration_test.go)

## VPN 部署与选品排查

1. 根据 [VPN 履约声明示例](../deploy/fulfillment/vpn.dev-go.example.yaml) 填写经营租户、展示名称及超时。配置工具生成两份服务 YAML 副本，保留输入和其余字段。省略 `-out` 可预览。
2. 应用 PostgreSQL 迁移并启用 VPN 账户管理、账户写入、PanelStore 和运行时设置。System 允许 Commerce 读取商城设置和用户名册，允许 VPN 读取 VPN 设置。 [RPC 部署与授权](rpc-oauth2.md)
3. 暂停新兑换后发布 VPN，再发布 Commerce。按固定履约 ID 回查已成交订单。验收后打开 `commerce.fulfillment.vpn.sales_enabled`。缺省停售。Saber 缺少交付方时核对服务注册、经营租户和策略。VPN 无可开通版本时检查已发布版本、面板及套餐绑定。
4. 回退时恢复发布前成对保存的 Commerce 与 VPN 镜像和配置。旧版本使用对应的旧监听、发现名及履约与运行时设置凭据。数据库和已成交任务保留，使用原履约 ID 核对未知结果。 [直接续期发布与恢复](database/vpn-direct-renewal.md)

对已有真实订单的环境，回退基线是已支持 PostgreSQL `000008` 直接续期、尚未迁移履约传输的同一批 Commerce 和 VPN。发布记录同时保存两份镜像摘要以及对应的 Commerce、VPN、System 和 Gateway 生效配置。旧版 Commerce 使用 `nacos:///service-vpn-fulfillment`，旧版 VPN 恢复履约专用监听及注册。旧版接收新旧订单前均须支持固定履约 ID、商品和直接续期快照。

```powershell
go run ./scripts/fulfillment-config.go -spec ./deploy/fulfillment/vpn.dev-go.example.yaml -commerce ./current/commerce-api.yaml -vpn ./current/vpn-api.yaml -out ./dist/fulfillment-preview
go test -tags=integration ./services/vpn/internal/server -run '^TestPostgreSQLVPN'
```

### VPN 运行时闸门

- 商城目录和选品读取缓存。新上架、在售规格修改和新兑换执行权威检查。VPN 兑换在预检之后、积分写事务之前再次读取商城设置，禁用 RPC 重试。
- 草稿绑定继续检查版本、租户和面板资格。VPN 通过 `vpn.subscription.commerce_fulfillment_enabled` 判断是否受理新履约。System 按机器身份、设置命名空间和租户授权。
- VPN 对新履约读取到显式关闭后，持久化 `NOT_DELIVERED` 与 `commerce_fulfillment_disabled`，保留原 ID。重复提交回放原记录。设置读取故障返回 `Unavailable`，Commerce 保持待核实及原积分结算。 [积分补偿工单](../.scratch/vpn/issues/12-fulfillment-reconciliation.md)
