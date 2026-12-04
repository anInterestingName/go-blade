# 积分充值发布与验收

## 发布

1. 在积分账本访问低峰备份 PostgreSQL，执行至 `000014`。为 Commerce 运行角色授予 `blade_commerce_payment_address` 的 SELECT、INSERT、UPDATE 权限，并核对现有支付表授权。旧版 Commerce 的结构摘要与迁移后的支付表不同，应在同一维护窗口切换服务。迁移失败由迁移事务回滚，修正后可重试。 [数据库契约](commerce-payment-recharge-contract.md)
2. 发布 Commerce、Gateway 和 Saber，加载新版 RPC 策略。网关以经过 OAuth2 和 TLS 验证的机器身份调用充值通知 RPC，常规用户操作继续透传认证后的身份。通过权限树按职责授权配置、本人充值、运营查看、退款、对账查看和登记处理。 [内网 RPC](rpc-oauth2.md) · [方法策略](../deploy/rpc/policies.json)
3. 在 Saber「商城 → 商城设置 → 支付与充值」（`/commerce/settings?section=payment-providers` / `payment-webhooks`，旧路径 `/commerce/payment-settings` 自动重定向至 `/commerce/settings?section=payment-providers`）填写公网回调域名和 Saber 的 HTTPS「我的积分」页面地址。初次保存前读取部署已有的 `PaymentNotifyOrigin`、`PaymentReturnURL`，保存后的数据库配置在线生效。商户通知路径为 `/blade-commerce/payment/notify/<CHANNEL>/<MERCHANT_ID>`，系统生成并提供复制。域名变更时保持原通知入口可达，直至存量订单处理完毕。内部加密密钥环文件通过部署 Secret 注入，后台显示就绪状态。
4. 保持充值总开关关闭，按签约产品在同页配置服务商、凭据、支付方式及首发档位。易支付 V1 使用 PID、Key 和 HTTPS 网关基地址，支持 `mapi.php`、GET/POST 签名通知和 `api.php?act=order`。通用 V1 缺少可移植的退款状态查询及幂等退款契约，系统对该渠道关闭自动退款。仅对已开通的产品和终端进行试点，核对小额收款、回调、积分、查单以及签约支持的退款后再开放。 [易支付 V1 协议](https://doc.open.daxpay.cn/api/epay) · [真实商户工单](../.scratch/commerce-payment-recharge/issues/10-live-merchant-acceptance.md)

## 运行与恢复

- 用户回跳后读取本人订单。渠道通知和原单查单经身份、签名、单号、金额及币种核对后写收款事实。只有积分账本及余额事务提交后，页面才显示已到账。
- 停止接收新单时关闭充值总开关。保留 Commerce、Gateway、原商户和密钥环，继续接收通知、查单、补记账及处理退款。凭据轮换先分发旧、新密钥到所有副本，再切换写入键。过期订单通过原渠道核实并关单，迟到的签名收款通知仍可确认原交易。
- 后台「充值订单」显示原商户、渠道交易号、到账流水及退款状态。重点观察长时间待到账、冻结、余额上限、退款核实中和占用恢复。按商户单号与账本来源 ID 核对，保留退款请求号。退款结果未确认时继续查原退款单。
- 「支付对账差异」登记处理人和说明。后台按北京时间扫描最近两个已出账日期的支付宝业务账单和微信交易账单，通联逐笔核对近七日已收款及已退款记录。超出自动扫描窗口、渠道不提供账单或商户历史变更时，以渠道账户报表和平台原单补充核对。 [微信交易账单字段](https://pay.wechatpay.cn/doc/v3/merchant/4013071246) · [支付宝账单说明](https://developer.alibaba.com/docs/doc.htm?articleId=121793&docType=1&treeId=826)
- 入口开放前若需恢复旧版，从迁移前备份恢复并处置备份后的业务变动。真实交易开始后先关闭入口并保留全部资金事实，使用前向修正恢复服务。 [迁移恢复边界](commerce-payment-recharge-contract.md#postgresql-000012-与发布)

## 模拟验收

| 场景 | 证据入口 |
| --- | --- |
| PostgreSQL 空库、存量升级、并发约束和既有积分数据 | [充值迁移集成测试](../services/commerce/internal/schema/payment_postgres_integration_test.go) |
| 原单恢复、并发通知、账户冻结及事务中断、退款占用与恢复 | [充值 PostgreSQL 集成测试](../services/commerce/internal/payment/recharge/) |
| 三渠道模拟签名、金额转换、支付指引与退款结果、账单解析 | [渠道测试](../services/commerce/internal/payment/channel/) |
| Gateway 通知和用户入参边界、OpenAPI、Saber 会话及页面 | [网关测试](../services/gateway/internal/handler/commerce_payment_settings_test.go) · [实施记录](../.scratch/commerce-payment-recharge/issues/09-integration-and-rollout.md) |
