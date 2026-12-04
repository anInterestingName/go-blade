# go-blade 开源支付选型

调研日期 2026-12-01。依据上游仓库、发行说明和支付机构开放平台。渠道能力以拟使用的商户主体、签约产品和实际终端为准，本轮未使用商户凭据跑通真实交易。

## 推荐清单

| 候选 | 覆盖与维护证据 | 适用场景 |
| --- | --- | --- |
| **GoPay (`go-pay/gopay`)** | Apache-2.0 的 Go SDK，覆盖支付宝、微信支付 API v3、通联、拉卡拉、扫呗等。可见发布版 `v1.5.123` 新增招行聚合支付 SDK，包含下单、查询、退款、账单与通知能力。 [渠道文档](https://github.com/go-pay/gopay) · [v1.5.123](https://github.com/go-pay/gopay/releases/tag/v1.5.123) | **当前工程首选。** 按实际签约产品接入直连或聚合，在 Go 服务内统一支付订单和回调处理。不同渠道的 SDK 方法及能力需逐项核对。 |
| **微信支付 API v3 + WXPayUtility、`smartwalle/alipay/v3`** | 微信支付官方文档建议用 Go 版 WXPayUtility 接入 API v3，旧服务端 SDK 已停止更新维护。`smartwalle/alipay` 为 MIT 社区 SDK，支持普通公钥、公钥证书与通知验签，标签页可见 `v3.2.31`。 [微信官方 SDK 说明](https://pay.wechatpay.cn/doc/v3/partner/4012083109) · [支付宝 SDK](https://github.com/smartwalle/alipay) · [标签](https://github.com/smartwalle/alipay/tags) | **双渠道直连备选。** 可以分别跟进微信和支付宝的接口变化，后续增加其他聚合商时单独实现适配。 |
| **JeePay (`jeequan/jeepay`)** | LGPL-3.0 自托管支付平台，普通商户与服务商模式、微信支付、支付宝、云闪付、聚合码，有运营端和商户端。采用 Java/Spring Boot、MySQL、Redis、MQ。可见发布版 `V3.2.9` 包含支付宝异步通知字段校验修订。 [源码与部署说明](https://github.com/jeequan/jeepay) · [V3.2.9](https://github.com/jeequan/jeepay/releases/tag/V3.2.9) | **需要独立支付后台时优先评估。** go-blade 可通过 HTTP 对接，自托管要增加 Java 和 MySQL 运维。已验证的聚合码是多钱包入口，具体第三方收单机构的通道另按实际版本核对。 |
| **DaxPay (`dromara/dax-pay`)** | 当前默认分支核心 README 标注 LGPL-3.0-or-later 和用户授权协议。开源通道列支付宝、微信、银联商务、抖音，拉卡拉、海科融通、斗拱、乐刷等聚合通道列为商业扩展。核心为 Java，通道子应用提供 Go 实现。可见发行 `4.0.0-beta11`。 [渠道及许可证](https://github.com/dromara/dax-pay) · [发行记录](https://github.com/dromara/dax-pay/releases/tag/4.0.0-beta11) | **自托管第二候选。** 有 PostgreSQL、Redis、Artemis 部署方案。部署前按候选发行核对稳定性、授权文件与所需付费通道。 |
| **Dujiao-Next** | GPL-3.0 的 Go 数字商品商城，支付指南覆盖支付宝、微信、易支付等回调。可见发布版 `v1.6.1`。 [支付指南](https://dujiao-next.com/payment/guide) · [许可证](https://github.com/dujiao-next/dujiao-next/blob/main/LICENSE) · [v1.6.1](https://github.com/dujiao-next/dujiao-next/releases/tag/v1.6.1) | **商城流程参考。** 可参考数字商品支付及渠道配置，接入现有 Commerce 时保留本地订单和履约边界。 |

## 商业聚合通道

- **拉卡拉开放平台聚合收银台**提供统一入口，支持微信、支付宝、银联二维码等，文档列出小程序、网页或 H5。 [官方产品说明](https://o.lakala.com/open/home/product/kfptjhsyt/5)
- **通联支付**的官方文档列出 H5 收银台、微信 JSAPI / 小程序、支付宝及银联主扫。 [通联核心产品文档](https://prodoc.allinpay.com/doc/627/)
- **汇付斗拱**提供 Go SDK 及支付接入资料，可作为已确定汇付签约时的适配来源。 [汇付 Go SDK](https://github.com/huifurepo/bspay-go-sdk) · [官方支付接入资料](https://github.com/huifurepo/dg-payment-skills)

开源 SDK 或网关解决软件接入。收款能力由上游签约决定，尤其要核对同一商户下的网站扫码、微信内 JSAPI、小程序、H5，以及退款和账单能力。易支付兼容属于接口协议，采用时仍要核对实际服务方及清结算路径。 [Dujiao-Next 渠道配置](https://dujiao-next.com/payment/guide) · [通联商户产品文档](https://prodoc.allinpay.com/doc/627/)

## 在当前项目的落点

按当前工程的自营单店和租户隔离模式，建议由 `services/commerce` 持有商品订单和履约，首期在其内部封装支付渠道适配。已经签约支付宝和微信时走直连，已签一家聚合机构时先接该机构。产品演进到独立运营后台、多业务复用或多个商户运营时，再评估 JeePay 或单独服务。现有积分结算按 `POINT` 入账，外部支付应记录独立的支付单和整数最小货币单位，人民币金额使用分。 [Commerce 决策](../adr/0003-commerce-points-first.md) · [现有积分结算](../../services/commerce/internal/settlement/settlement.go) · [服务接入契约](../service-foundation-contract.md)

首期验证按下单、服务端验签通知、查单补偿、退款、账单对账串起来。支付确认核对商户和订单归属、金额、币种与渠道交易号，持久化幂等并处理重复通知和支付与关单竞争，再推进 Commerce 履约。用户端路由和支付机构回调登记在 OpenAPI，后者按上游协议验签。 [服务接入契约](../service-foundation-contract.md) · [JeePay 支付宝异步通知业务校验](https://github.com/jeequan/jeepay/releases/tag/V3.2.9)
