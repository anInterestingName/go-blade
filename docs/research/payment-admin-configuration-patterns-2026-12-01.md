# 商城支付后台配置调研

核对日期为 2026-12-01。依据上游官方文档和 go-blade、Saber 工作区源码，当前运行实例和真实商户交易尚未核验。

## 产品对标

| 产品 | 官方资料中可核实的做法 |
| --- | --- |
| Sub2API v0.2.26 | 在同一个支付设置页管理总开关、交易规则和服务商实例，按类型显示凭据字段。易支付表单提供 PID、PKey、API 地址和可选通道 ID，异步通知与用户回跳地址根据站点域名生成。结账显示支付宝或微信支付，后台选择其走官方直连还是易支付。 [支付指南](https://github.com/Wei-Shaw/sub2api/blob/v0.2.26/docs/PAYMENT_CN.md) |
| JeePay | 运营后台为商户应用先配置支付接口参数，再配置支付方式。特约商户需要先建立服务商及其支付参数。配置完成后可从商户系统发起支付测试。 [系统使用](https://docs.jeequan.com/docs/jeepay/jeepay-1dbdn8bqgo270) |
| WooCommerce | 在统一的 Payments 设置中启用和管理支付服务商，并调整结账展示顺序。 [Payments 设置](https://woocommerce.com/document/configuring-woocommerce-settings/#payments-settings) |
| Dujiao-Next | 后台新建支付渠道时即可输入商户参数与回调。易支付支持网关地址、商户 ID、V1 密钥或 V2 公私钥、通知地址和用户回跳地址。 [支付配置与回调指南](https://dujiao-next.com/payment/guide) |

## 建议采用的后台流程

采用 Sub2API 的配置流程，在 Saber「商城管理 → 支付设置」集中完成新增服务商、填写凭据、检查配置、绑定支付方式和启用收银台。单个服务商代表一个可独立管理的签约商户，列表显示名称、渠道、商户号、支持的支付方式、配置状态和启停。行内打开同页抽屉，按渠道展示字段。首期每种支付方式绑定一个启用商户。若此次交付目标是填 PID、Key 和网关后即可真实收款，首期须同时交付可实际交易的易支付适配器。由已签约服务商的协议确定首发支持 V1 共享密钥或 V2 公私钥，并验证对应的下单、回调验签、查单和签约范围内的退款。

- 支付宝、微信支付、通联使用已有适配器和对应的 AppID、商户号、私钥、平台公钥或证书字段。易支付使用 PID、Key 或公私钥、第三方 API 地址。通联与易支付使用各自协议。 [渠道工厂](../../services/commerce/internal/payment/channel/http.go) · [凭据校验](../../services/commerce/internal/payment/channel/support.go)
- 在页面中分别展示第三方 API 地址、本系统异步通知地址、付款完成回跳地址。支持自定义网关的渠道填写经授权的 HTTPS 地址。由具备相应权限的平台管理员在同一页设置已接入的公网 HTTPS 回调域名和允许的 Saber 回跳地址，现有部署值迁移为初始默认值。页面预览并支持复制由回调域名与内部商户 ID 生成的通知地址，域名切换期间已有订单使用的通知入口保留可达。加密主密钥由部署注入，页面仅显示是否就绪。支付业务配置在页面保存并在线生效。 [配置字段](../../services/commerce/internal/config/config.go) · [发布与验收](../commerce-payment-recharge-rollout.md)
- 状态区提示缺少凭据、未绑定有效商户、回调域名未就绪等具体原因。配置检查先验证本地字段，渠道支持时再做实际验证。收款和回调通路以授权的小额支付和原路退款验证。 [真实商户验收](../commerce-payment-recharge-rollout.md)
- 新单使用最新绑定。回调、查单和退款继续按原支付单关联的商户处理。密钥保存后仅返回配置状态，更新时保留版本管理。 [充值契约](../commerce-payment-recharge-contract.md)

## 与当前实现的差距

工作区已有商城设置里的支付配置区、商户与凭据维护、支付宝和微信支付绑定、充值档位和总开关。支付业务数据已有持久化和凭据版本机制。现有页面交互要求有查看与编辑权限，商户基本信息、凭据和方式绑定分别编辑，第三方网关地址及易支付适配尚未提供。部署层设置了公开回调源站、回跳地址和支付专用加密密钥环。首期改造可沿用 Commerce 的商户、配置和支付单模型，优先补齐同页配置流程、开通状态和地址展示。 [支付配置契约](../commerce-payment-recharge-contract.md) · [支付配置 RPC](../../api/proto/commerce/v1/payment.proto) · [权限迁移](../../deploy/sql/postgresql/migrations/000013_commerce_payment_actions.up.sql)

相关记录见 [Sub2API 配置化支付](configurable-payment-sub2api-2026-12-01.md) 和 [开源支付选型](open-source-payment-selection-2026-12-01.md)。
