// Package channel 将渠道协议转换为 Commerce 使用的收款、退款和对账事实。
package channel

import (
	"context"
	"errors"
	"net/http"
	"time"
)

const (
	// Alipay 是支付宝直连渠道及支付方式。
	Alipay = "ALIPAY"
	// WeChat 是微信直连渠道及支付方式。
	WeChat = "WECHAT"
	// Allinpay 是通联收银宝聚合渠道。
	Allinpay = "ALLINPAY"
	// Epay 是支持 PID 和共享密钥的易支付 V1 渠道。
	Epay = "EPAY"
	// EpayV2 是支持 PID 与 RSA2 非对称签名的易支付 V2 标准渠道。
	EpayV2 = "EPAY_V2"
	// Desktop 表示支持网页跳转或他设备扫码的终端。
	Desktop = "DESKTOP"
	// Mobile 表示手机网页终端。
	Mobile = "MOBILE"
	// CNY 表示人民币，以整数分计量。
	CNY = "CNY"
)

var (
	// ErrCredentials 表示商户配置无法构造指定渠道。
	ErrCredentials = errors.New("invalid payment merchant credentials")
	// ErrUnsupported 表示渠道未实现指定操作或终端。
	ErrUnsupported = errors.New("unsupported payment channel operation")
	// ErrRequest 表示渠道调用缺少合法参数。
	ErrRequest = errors.New("invalid payment channel request")
	// ErrUnknown 表示上游结果无法确认，应以原商户单号查单。
	ErrUnknown = errors.New("payment channel outcome unknown")
	// ErrSignature 表示原始通知或应答未通过签名验证。
	ErrSignature = errors.New("invalid payment channel signature")
	// ErrMismatch 表示通过签名验证的事实和请求或商户配置不一致。
	ErrMismatch = errors.New("payment channel transaction mismatch")
)

// PaymentState 表示渠道确认的支付结果。
type PaymentState string

const (
	// PaymentUnknown 表示需要用原商户单号继续查单。
	PaymentUnknown PaymentState = "UNKNOWN"
	// PaymentPending 表示渠道已受理，等待买家支付。
	PaymentPending PaymentState = "PENDING"
	// PaymentPaid 表示渠道确认实收。
	PaymentPaid PaymentState = "PAID"
	// PaymentClosed 表示渠道确认关闭付款。
	PaymentClosed PaymentState = "CLOSED"
	// PaymentNotFound 表示渠道确认当前商户单号尚无记录。
	PaymentNotFound PaymentState = "NOT_FOUND"
)

// RefundState 表示渠道确认的退款结果。
type RefundState string

const (
	// RefundUnknown 表示结果不明，应继续查单并保持积分占用。
	RefundUnknown RefundState = "UNKNOWN"
	// RefundPending 表示受理中。
	RefundPending RefundState = "PENDING"
	// RefundSucceeded 表示确认退款（到账状态由渠道协议定义）。
	RefundSucceeded RefundState = "SUCCEEDED"
	// RefundFailed 表示渠道明确关闭或拒绝退款。
	RefundFailed RefundState = "FAILED"
	// RefundNotFound 表示渠道确认当前退款单号尚无记录。
	RefundNotFound RefundState = "NOT_FOUND"
)

// Merchant 保存由 Commerce 装配的商户身份与已解密的当前凭据。
type Merchant struct {
	Provider    string
	MerchantRef string
	AppRef      string
	Fields      map[string]string
	// GatewayURL 是商户创建时固定的易支付 API 基地址。
	GatewayURL string
}

// CheckoutRequest 携带原商户单号、金额快照和交互参数。
type CheckoutRequest struct {
	OrderNo, Method, Terminal, Subject string
	AmountFen                          int64
	ExpiresAt                          time.Time
	NotifyURL, ReturnURL               string
	// ClientIP 是网关从请求连接及可信代理解析的买家地址。
	ClientIP string
}

// Checkout 提供终端支付动作和当前渠道状态。
type Checkout struct {
	State       PaymentState
	Kind, Value string
}

// Payment 表示可与本地充值快照核对的渠道交易事实。
type Payment struct {
	State       PaymentState
	OrderNo     string
	TradeNo     string
	MerchantRef string
	AppRef      string
	AmountFen   int64
	Currency    string
	PaidAt      time.Time
	HasRefund   bool
	// Method 是渠道明确返回的支付方式，缺省时由原渠道身份确定。
	Method string
}

// RefundRequest 使用本地持久的退款单号对原交易发起整笔退款或查单。
type RefundRequest struct {
	OrderNo, TradeNo, RefundNo, Reason string
	AmountFen                          int64
}

// Refund 表示渠道退款事实，未知状态下部分字段允许为空。
type Refund struct {
	State         RefundState
	OrderNo       string
	TradeNo       string
	RefundNo      string
	ChannelNumber string
	AmountFen     int64
	Currency      string
	RefundedAt    time.Time
}

// Notice 携带来源的 HTTP 请求头和原始字节。
type Notice struct {
	Header http.Header
	Body   []byte
}

// Acknowledgement 是渠道要求的 HTTP 应答。
type Acknowledgement struct {
	Status      int
	ContentType string
	Body        []byte
}

// Adapter 提供单个商户实例的渠道交互。
type Adapter interface {
	Checkout(context.Context, CheckoutRequest) (Checkout, error)
	QueryPayment(context.Context, string) (Payment, error)
	ClosePayment(context.Context, string) (PaymentState, error)
	VerifyPaymentNotice(context.Context, Notice) (Payment, error)
	AcknowledgePayment(persisted bool) Acknowledgement
	Refund(context.Context, RefundRequest) (Refund, error)
	QueryRefund(context.Context, RefundRequest) (Refund, error)
	TradeBill(context.Context, time.Time) ([]byte, error)
}

// NotificationHeaders 返回指定渠道需要网关原样透传的签名头。
func NotificationHeaders(provider string) []string {
	if provider == WeChat {
		return []string{"Wechatpay-Serial", "Wechatpay-Signature", "Wechatpay-Timestamp", "Wechatpay-Nonce"}
	}
	return nil
}

// PaymentAcknowledgement 返回渠道协议要求的通知应答。
func PaymentAcknowledgement(provider string, persisted bool) Acknowledgement {
	if provider == WeChat {
		if persisted {
			return Acknowledgement{Status: http.StatusNoContent}
		}
		return Acknowledgement{Status: http.StatusInternalServerError, ContentType: "application/json",
			Body: []byte(`{"code":"FAIL","message":"Notification was not accepted"}`)}
	}
	body := "failure"
	if persisted {
		body = "success"
	}
	return Acknowledgement{Status: http.StatusOK, ContentType: "text/plain", Body: []byte(body)}
}
