# 充值渠道适配

Commerce 通过 `channel.New` 按商户实例构造支付渠道适配器（支付宝、微信、通联使用 GoPay v1.5.123 客户端，易支付使用标准 V1 HTTP/MD5 协议），输入租户已授权读取的商户身份和当前版本凭据。同一实例的历史凭据可分别构造通知验签器。所有渠道内部统一使用整数分，支付宝与易支付在协议边界转换为两位小数的元金额。 [GoPay 固定版本](https://github.com/go-pay/gopay/releases/tag/v1.5.123)

| 渠道 | 买家终端 | 开通所需渠道产品 |
| --- | --- | --- |
| 支付宝直连 | 桌面网页跳转。移动网页由该商户单独启用。 | `alipay.trade.page.pay`，以及启用移动时的 `alipay.trade.wap.pay`。 [电脑网站支付](https://opendocs.alipay.com/open/028r8t) · [手机网站支付](https://opendocs.alipay.com/open/02ivbs) |
| 微信直连 | 桌面展示 Native 二维码。 | 普通商户微信支付 API v3 Native，按配置校验微信支付公钥 ID 及公钥。 [Native 开发指引](https://pay.wechatpay.cn/doc/v3/merchant/4012791891) |
| 通联聚合 | 桌面展示支付宝 `A01` 或微信 `W01` 二维码。 | 收银宝统一下单 API 版本 `11`，RSA 签名。运营按签约渠道分别启用绑定。 [统一支付](https://prodoc.allinpay.com/project-17/doc-256/) |
| 易支付 V1 (`EPAY`) | 桌面优先扫码（缺省回退网页跳转），移动网页跳转（缺省回退扫码），支持支付宝与微信。 | 标准易支付 V1 接口（`/mapi.php` 下单、`/api.php?act=order` 原单查询、MD5 签名通知）。创建商户时固定规范化 HTTPS 公网 API 基地址（禁止端口、裸 IP、单标签主机名与非公网地址）。 |

| 渠道 | 凭据字段 |
| --- | --- |
| 支付宝 | 应用私钥 `private_key`、支付宝公钥 `public_key`。已签约手机网站支付时写入 `wap_enabled = "true"`，缺省关闭。商户引用为支付宝收款方 ID，应用引用为应用 ID。 |
| 微信 | 商户私钥 `private_key`、微信支付公钥 `public_key`、商户证书序列号 `merchant_serial`、微信支付公钥 ID `platform_serial`、32 字节 `api_v3_key`。商户引用为商户号，应用引用为 AppID。 |
| 通联 | 商户私钥 `private_key`、通联公钥 `public_key`，以及使用集团代理参数时的 `org_id`。商户引用为 `cusid`，应用引用为 `appid`。 |
| 易支付 V1 | 共享签名密钥 `merchant_key`（不可包含控制字符或首尾空白，长度不超过 256 字节）。商户引用为 `pid`，应用引用为规范化 `GatewayURL` 摘要。 |

RSA 渠道私钥接收未加密的 PKCS#1 或 PKCS#8 RSA PEM，公钥接收 RSA SubjectPublicKeyInfo PEM，密钥长度至少 2048 位。各商户凭据分别保存，通过历史支付单引用选择对应实例。

## 状态和恢复

- 支付宝客户端固定使用 `Asia/Shanghai` 北京时间签发 `timestamp`。网页下单签发浏览器跳转地址。买家到达支付宝前查单可能返回 `ACQ.TRADE_NOT_EXIST`，需结合原单有效期判断是否结束。查单及通知的 `TRADE_SUCCESS` 和 `TRADE_FINISHED` 表示收到款，已关闭但含支付时间的交易需要核对外部退款。整笔退款使用同一个 `out_request_no`，确定终态拒绝码（如 `ACQ.TRADE_NOT_EXIST`、`ACQ.TRADE_HAS_CLOSE`、`ACQ.REASON_TRADE_REFUND_FEE_ERR`）结案为失败，余额不足等可恢复错误保持未知待退避重试；确认资金变动和退款时间后记录成功。退款状态不明时调用 `alipay.trade.fastpay.refund.query`。账单通过支付宝签名返回的下载地址获取，无交易日返回 `ISP.BILL_NOT_EXIST`/`ACQ.BILL_NOT_EXIST` 时返回空账单供本地反向核对。 [交易查询](https://opendocs.alipay.com/open/02e7gm) · [退款](https://opendocs.alipay.com/open/02e7go) · [退款查询](https://opendocs.alipay.com/open/02e7gp)
- 微信验签后解密通知，校验 5 分钟时间窗和平台公钥序列号。HTTP 5xx 响应直接归类为 `ErrUnknown` 避免无签名网关错误误报签名异常。查单 `SUCCESS` 表示已付款，`REFUND` 仍携带原付款事实和退款信号，`CLOSED`/`REVOKED` 表示关闭；未支付或已关闭订单允许 `trade_type` 为空，已付款/已退款订单严格校验 `NATIVE`。退款提交同一商户退款号后查单确认终态，确定终态拒绝码（`ORDER_NOT_EXIST`、`TRADE_OVERDUE`、`PARAM_ERROR`）结案为失败，`NOT_ENOUGH` 等可恢复错误保持未知待重试；已确认 `CLOSED` 结案为失败，`ABNORMAL` 继续保持待核对。无交易日返回 `NO_STATEMENT_EXIST` 时返回空账单，下载账单校验体积上限与签名清单 SHA-1。 [Native 开发指引](https://pay.wechatpay.cn/doc/v3/merchant/4012791891) · [微信验签说明](https://pay.wechatpay.cn/doc/v3/partner/4013059030) · [退款结果异常处理](https://pay.wechatpay.cn/doc/v3/merchant/4012791886)
- 通联统一下单的 `0000` 表示取得二维码。交易通知及查单确认 `0000` 后才表示收到款，`initamt` 为空时回退 `trxamt`，空 `trxstatus` 归类为 `ErrUnknown`。`2000`、`2008` 继续查单，`1001` 表示未查到。退款以原通联流水号提交，并通过原退款请求号查询成功、金额及时间。收银宝账单文件下载属于独立的商户服务签约，统一下单适配器支持逐笔交易及退款查询。 [交易通知](https://prodoc.allinpay.com/doc/2331/) · [统一查询](https://prodoc.allinpay.com/doc/2330/) · [交易返回码](https://prodoc.allinpay.com/doc/2320/) · [统一退款](https://prodoc.allinpay.com/doc/258/) · [对账服务接口](https://prodoc.allinpay.com/doc/2101/)
- 易支付 V1 通过 `/mapi.php` 下单（MD5 签名，返回扫码串或 HTTPS 跳转页）并通过 `/api.php?act=order` 主动查单（明确返回订单不存在时映射为 `NOT_FOUND`）；通用 V1 不提供标准关单、原路退款和账单文件下载能力，`ClosePayment` 保持待查由后台低频补查，退款和对账文件返回 `ErrUnsupported`，对账通过逐笔查单完成。

所有渠道调用复用统一出站 HTTP 超时和熔断，在发往外部网关前统一剥离 `Blade-Tenant-Id`、`traceparent`、`tracestate`、`X-Trace-Id` 等内部请求头，保持 TLS 证书验证并禁止自动重定向。易支付按规范化网关主机隔离熔断器（上限 64 个独立主机，超出后回退共享客户端）并在拨号层强制仅允许公网 IP 的 443 端口。SDK 请求、响应正文和签名材料不进入日志。出站调用禁用自动重试，超时和不确定应答回到原单查单。支付宝、通联和易支付通知返回渠道协议的纯文本应答，微信成功通知返回 HTTP 204；表单通知统一拦截含 `&`/`=` 参数名或含 `&` 参数值的走私载荷。业务侧在指定渠道及原商户完成签名、订单归属和金额校验，并持久化事实后调用成功应答。

验收测试使用固定 RSA/MD5 样例和受控传输，覆盖金额转换、合法通知、签名错误、参数走私、时区校验、出站脱敏、SSRF 防护、未知结果、无交易日账单及退款状态。
