# Sub2API 配置化支付与 go-blade 接入评估

核对日期 2026-12-01，Sub2API 样本为 `v0.2.26`。基于支付指南、源码和本仓库的配置及履约实现，尚未使用真实商户号联调。 [Sub2API 发行记录](https://github.com/Wei-Shaw/sub2api/releases/tag/v0.2.26)

## Sub2API 的做法

| 位置 | 已核实的行为 |
| --- | --- |
| 买家支付方式 | 前台展示支付宝、微信支付等方式。每种方式由后台绑定一个来源，支付宝和微信均可选择官方直连或易支付，启用但未绑定来源时隐藏。 [支付方式路由](https://github.com/Wei-Shaw/sub2api/blob/v0.2.26/docs/PAYMENT_CN.md#前台可见支付方式路由) |
| 服务商实例 | 同一来源可设多个商户实例，各自设置启停、支持方式、限额、退款权限和排序，支持轮询及最少金额分流。 [实例管理](https://github.com/Wei-Shaw/sub2api/blob/v0.2.26/docs/PAYMENT_CN.md#服务商实例管理) |
| 存量订单 | 下单记录实例 ID、来源及商户身份快照，退款按订单已保存的绑定定位实例。回调先选验签候选，再验证签名并处理支付结果。 [订单快照](https://github.com/Wei-Shaw/sub2api/blob/v0.2.26/backend/internal/service/payment_order.go#L260) · [退款实例](https://github.com/Wei-Shaw/sub2api/blob/v0.2.26/backend/internal/service/payment_refund.go#L47) · [回调处理](https://github.com/Wei-Shaw/sub2api/blob/v0.2.26/backend/internal/handler/payment_webhook_handler.go#L79) |
| 复用方式 | 上游支付指南面向余额充值，仓库许可证为 LGPL-3.0。建议参考产品设计和订单绑定，在 Commerce 内实现，GoPay 继续承担渠道协议和验签工具。 [支付流程](https://github.com/Wei-Shaw/sub2api/blob/v0.2.26/docs/PAYMENT_CN.md#支付流程) · [许可证](https://github.com/Wei-Shaw/sub2api/blob/v0.2.26/LICENSE) · [GoPay](https://github.com/go-pay/gopay/tree/v1.5.123) |

## 在 Commerce 中落地

**可行。** 首期部署在 `services/commerce`，由 `OperatingTenantID` 指定的唯一经营租户持有支付订单和渠道配置。Saber 已有商城设置页，可在商城管理增加「支付方式」和「商户渠道」配置。比如支付宝和微信支付起初都走通联商户 A，后来将支付宝改绑支付宝直连 B，随后仅新支付宝单走 B，微信支付和既有通联订单继续走 A。已有适配器的新账号、启停和绑定可在线生效。接入新协议需要新增适配器并发布。 [经营租户配置](../../services/commerce/internal/config/config.go) · [商城设置接口](../../services/gateway/internal/handler/commerce_settings.go)

- **配置归属**。现有 `pkg/settings` 能承载租户级布尔总开关。商户实例、支付方式绑定和变更版本由 Commerce 在 PostgreSQL 持久化。密钥采用写入后仅显示状态的后台体验，主密钥由部署注入，密文可用 `pkg/crypto` 以租户、实例、版本绑定。回调域名由部署配置确定，可填写的聚合网关地址按渠道约束。 [运行时设置](../runtime-settings-guide.md) · [布尔设置类型](../../pkg/settings/definition.go) · [加密实现](../../pkg/crypto/aad.go)
- **切换语义**。首期每种支付方式绑定一个启用实例。创建支付单时保存支付方式、原商户实例、配置版本引用、金额分和币种。切换或停用只影响新单，原实例保留回调验签、查单和退款能力，直到旧单按留存规则处理完。密钥轮换始终绑定原商户身份，验签按渠道的证书或密钥版本处理，主动查单与退款可使用同一商户当前有效的凭据。第三方下单结果不明确时先核实原单状态，防止重复收款。
- **已支付确认**。验签后核对租户及商户归属、支付单号、金额、币种和渠道交易号。支付单确认、商城订单结算与持久化履约任务在同一个本地事务提交。查单补偿走同一确认入口，退款状态跟随渠道终态，人民币和积分使用各自的计价单位。 [商城决策](../adr/0003-commerce-points-first.md) · [履约契约](../commerce-fulfillment-contract.md)

首期验收覆盖配置切换时的在途订单、原通道停新单后的回调和退款、重复通知、上游响应超时及多租户隔离。多商户自动分流、动态限额和易支付协议兼容，可按实际签约场景逐步增加。
