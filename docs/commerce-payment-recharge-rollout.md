# 积分充值发布与验收

## 发布

1. 在积分账本访问低峰备份 PostgreSQL，按顺序执行增量迁移至 `000021`（覆盖支付地址、Payment UX v2、统一设置中心菜单、商户自定义回调地址、充值优惠码、退款审核与工作台收件箱、以及易支付 V1 退款与 `EPAY_V2` 约束）。为 Commerce 运行角色核对并授予全部支付/优惠码表（及 Desk 收件箱表）的所需权限；`000021` 仅变更 4 张既有支付表约束与列，无需新增表级授权，且存量 `EPAY` 商户保留 `allow_refund = false, allow_user_refund = false` 零破坏兼容。旧版 Commerce 的结构摘要与迁移后的支付表不同，应在同一维护窗口切换服务。迁移失败由迁移事务回滚，修正后可重试。 [数据库契约](commerce-payment-recharge-contract.md)
2. 发布 Commerce、Gateway 和 Saber，加载新版 RPC 策略（`deploy/rpc/policies.json` 覆盖全部 27 个 `CommercePaymentService` RPC：其中 `NotifyPayment` 保持精确 `machine` 规则，`ResolveManualRefund` 及常规业务 RPC 使用 `user` 委托身份）。通过权限树按职责授权配置、本人充值、运营查看、退款（含审核与人工核实结案 `commerce:payment:refund`）、对账查看和登记处理。 [内网 RPC](rpc-oauth2.md) · [方法策略](../deploy/rpc/policies.json)
3. 在 Saber「商城 → 商城设置 → 支付与充值」（`/commerce/settings?section=payment-providers` / `payment-webhooks`，旧路径 `/commerce/payment-settings` 自动重定向至 `/commerce/settings?section=payment-providers`）填写公网回调域名和 Saber 的 HTTPS「我的积分」页面地址。初次保存前读取部署已有的 `PaymentNotifyOrigin`、`PaymentReturnURL`，保存后的数据库配置在线生效。商户通知路径为 `/blade-commerce/payment/notify/<CHANNEL>/<MERCHANT_ID>`（其中 `EPAY` 与 `EPAY_V2` 同时支持 GET/POST 回调，其他渠道仅支持 POST），系统生成并提供复制。域名变更时保持原通知入口可达，直至存量订单处理完毕。内部加密密钥环文件通过部署 Secret 注入，后台显示就绪状态。
4. 保持充值总开关关闭，按签约产品在同页配置服务商、凭据、支付方式及首发档位。全渠道（含 `EPAY` 与 `EPAY_V2`）新建与存量商户默认 `allow_refund = false, allow_user_refund = false`，并强制约束 `allow_user_refund => allow_refund`：
   - **易支付 V1 (`EPAY`)**：使用 PID、`merchant_key` 与规范化公网 HTTPS 网关基地址，支持 `/mapi.php`、GET/POST MD5 签名通知、`/api.php?act=order`（含已退态识别）与 `/api.php?act=refund` 整笔原路退款。为 `EPAY` 商户开启 `allow_refund` 前，必须先在易支付商户后台启用订单退款 API 并小额验证；因 V1 缺乏独立退款查询接口，发生超时、5xx 或未知提示时系统通过 At-Most-Once 防重发屏障绝不自动重发并转入 `MANUAL_CONFIRM`（保持积分锁定），需由具备 `commerce:payment:refund` 权限的运营核实易支付后台资金流水后完成人工核实结案（并发版本冲突返回 `48232`）。
   - **易支付 V2 (`EPAY_V2`)**：使用 PID、规范化公网 HTTPS 网关基地址、≥ 2048 位商户 RSA 私钥（PKCS#1/PKCS#8）与平台 RSA 公钥（SPKI），支持 `/api/pay/*` 标准下单、查单、关单（不支持时平滑降级并保留 30 分钟优惠码释放与 7 天补查）、GET/POST RSA2 通知、幂等退款与退款查询。上线前须确保服务器时钟与上游偏差在 ±300 秒内，并通过 `TestPaymentMerchant` 四段只读诊断验证凭据、公网 443 TLS、回调地址与协议验签全通。
   仅对已开通的产品和终端进行试点，核对小额收款、回调、积分、查单以及签约支持的退款后再开放。 [渠道协议说明](../services/commerce/internal/payment/channel/README.md) · [易支付 V1 协议](https://doc.open.daxpay.cn/api/epay)

## 运行与恢复

- 用户回跳后读取本人订单。渠道通知和原单查单经身份、签名、单号、金额及币种核对后写收款事实。只有积分账本及余额事务提交后，页面才显示已到账。
- 停止接收新单时关闭充值总开关。保留 Commerce、Gateway、原商户和密钥环，继续接收通知、查单、补记账及处理退款。凭据轮换先分发旧、新密钥到所有副本，再切换写入键。过期订单通过原渠道核实并关单，迟到的签名收款通知仍可确认原交易。
- 后台「充值订单」与「退款审核」显示原商户、渠道交易号、到账流水、退款状态及人工核实审计记录。重点观察长时间待到账、冻结、余额上限、待人工核实（`MANUAL_CONFIRM`，运营工作台同时收到 `PAYMENT_REFUND_MANUAL` 待办，滞留满 1 小时记 `REFUND_STALLED`）和占用恢复；买家侧对 `MANUAL_CONFIRM` 保持通用“审核通过，退款处理中”展示。按商户单号、渠道交易号与账本来源 ID 核对，保留退款请求号；支持退查的渠道结果未确认时继续查原退款单，V1 异常单须登录易支付后台核实资金流水后再提交人工结案。
- 「支付对账差异」登记处理人和说明。后台按北京时间扫描最近两个已出账日期的支付宝业务账单和微信交易账单，通联与 `EPAY_V2` 逐笔核对近七日已收款及已退款记录，`EPAY` V1 逐笔核对收款事实并跳过无 `QueryRefund` 的退款查询以消除虚警。超出自动扫描窗口、渠道不提供账单或商户历史变更时，以渠道账户报表和平台原单补充核对。 [微信交易账单字段](https://pay.wechatpay.cn/doc/v3/merchant/4013071246) · [支付宝账单说明](https://developer.alibaba.com/docs/doc.htm?articleId=121793&docType=1&treeId=826)
- 入口开放前若需恢复旧版，从迁移前备份恢复并处置备份后的业务变动。真实交易开始后先关闭入口并保留全部资金事实，使用前向修正恢复服务。 [迁移恢复边界](commerce-payment-recharge-contract.md#postgresql-000012-与发布)

## 模拟验收

| 场景 | 证据入口 |
| --- | --- |
| PostgreSQL 空库、存量升级（至 `000021`）、并发约束和既有积分数据 | [充值迁移集成测试](../services/commerce/internal/schema/payment_postgres_integration_test.go) |
| 原单恢复、并发通知、账户冻结、V1 防重发与 `MANUAL_CONFIRM` 人工结案、V2 自动退款与对账 | [充值 PostgreSQL 集成测试](../services/commerce/internal/payment/recharge/) |
| 五渠道（含 `EPAY` V1 退款白名单与 `EPAY_V2` RSA2/±300s/关单降级）模拟签名、金额转换、支付指引、退款与账单 | [渠道测试](../services/commerce/internal/payment/channel/) |
| Gateway `EPAY_V2` 通知、`ResolveManualRefund` 鉴权与严格解码、OpenAPI、Saber 会话及页面 | [网关测试](../services/gateway/internal/handler/commerce_payment_settings_test.go) |
