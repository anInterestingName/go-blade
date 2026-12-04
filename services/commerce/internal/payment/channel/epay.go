// Package channel 支持使用 PID 和共享密钥的易支付 V1 接口。
package channel

import (
	"context"
	"crypto/md5"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/netip"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/go-blade/pkg/httpclient"
)

type epayAdapter struct {
	pid, app, key, gateway string
	client                 *httpclient.Client
}

// NormalizeEpayGateway 规范化商户不可变的 HTTPS API 基地址。
func NormalizeEpayGateway(raw string) (string, error) {
	u, ok := secureURL(strings.TrimSpace(raw))
	if !ok || len(raw) > 512 || u.ForceQuery || u.RawQuery != "" || u.Opaque != "" ||
		strings.ContainsAny(raw, "#\\") || strings.Contains(u.Host, ":") ||
		!strings.Contains(u.Hostname(), ".") || strings.HasSuffix(u.Hostname(), ".") {
		return "", ErrCredentials
	}
	if _, err := netip.ParseAddr(u.Hostname()); err == nil {
		return "", ErrCredentials
	}
	u.Host = strings.ToLower(u.Host)
	return strings.TrimRight(u.String(), "/"), nil
}

func newEpay(m Merchant, client *httpclient.Client) (*epayAdapter, error) {
	gateway, err := NormalizeEpayGateway(m.GatewayURL)
	if err != nil {
		return nil, err
	}
	return &epayAdapter{pid: m.MerchantRef, app: m.AppRef, key: m.Fields["merchant_key"], gateway: gateway, client: client}, nil
}

func epaySign(fields url.Values, key string) string {
	names := make([]string, 0, len(fields))
	for name := range fields {
		if name != "sign" && name != "sign_type" && fields.Get(name) != "" {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	pairs := make([]string, 0, len(names))
	for _, name := range names {
		pairs = append(pairs, name+"="+fields.Get(name))
	}
	sum := md5.Sum([]byte(strings.Join(pairs, "&") + key))
	return hex.EncodeToString(sum[:])
}

// Checkout 创建易支付订单并返回扫码内容或 HTTPS 收银台地址。
func (a *epayAdapter) Checkout(ctx context.Context, r CheckoutRequest) (Checkout, error) {
	if err := validateCheckout(Epay, r); err != nil {
		return Checkout{}, err
	}
	method, device := "alipay", "pc"
	if r.Method == WeChat {
		method = "wxpay"
	}
	if r.Terminal == Mobile {
		device = "mobile"
	}
	fields := url.Values{
		"pid": {a.pid}, "type": {method}, "out_trade_no": {r.OrderNo}, "notify_url": {r.NotifyURL},
		"name": {r.Subject}, "money": {fenToYuan(r.AmountFen)}, "device": {device}, "sign_type": {"MD5"},
	}
	if r.ReturnURL != "" {
		fields.Set("return_url", r.ReturnURL)
	}
	if ip, err := netip.ParseAddr(r.ClientIP); err == nil {
		fields.Set("clientip", ip.Unmap().String())
	}
	fields.Set("sign", epaySign(fields, a.key))
	var result struct {
		Code   epayValue `json:"code"`
		PayURL string    `json:"payurl"`
		QRCode string    `json:"qrcode"`
	}
	if err := a.call(ctx, "/mapi.php", fields, &result); err != nil || result.Code != "1" {
		return Checkout{}, ErrUnknown
	}
	qr := result.QRCode != "" && len(result.QRCode) <= 4096 && !strings.ContainsAny(result.QRCode, "\r\n\x00")
	if r.Terminal == Desktop && qr {
		return Checkout{State: PaymentPending, Kind: "QR", Value: result.QRCode}, nil
	}
	if _, ok := secureURL(result.PayURL); ok && len(result.PayURL) <= 4096 && !strings.Contains(result.PayURL, "\\") {
		return Checkout{State: PaymentPending, Kind: "REDIRECT", Value: result.PayURL}, nil
	}
	if qr {
		return Checkout{State: PaymentPending, Kind: "QR", Value: result.QRCode}, nil
	}
	return Checkout{}, ErrUnknown
}

type epayValue string

func (v *epayValue) UnmarshalJSON(raw []byte) error {
	if string(raw) == "null" {
		*v = ""
		return nil
	}
	if len(raw) > 0 && raw[0] == '"' {
		return json.Unmarshal(raw, (*string)(v))
	}
	*v = epayValue(raw)
	return nil
}

func (a *epayAdapter) call(ctx context.Context, path string, fields url.Values, result any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.gateway+path, strings.NewReader(fields.Encode()))
	if err != nil {
		return ErrRequest
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	return a.doJSON(req, result)
}

func (a *epayAdapter) callGet(ctx context.Context, path string, query url.Values, result any) error {
	endpoint := a.gateway + path
	if encoded := query.Encode(); encoded != "" {
		endpoint += "?" + encoded
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return ErrRequest
	}
	return a.doJSON(req, result)
}

func (a *epayAdapter) doJSON(req *http.Request, result any) error {
	resp, err := a.client.DoWithRoute(req, "/payment-channel")
	if err != nil {
		return ErrUnknown
	}
	raw, err := readChannelResponse(resp, maxChannelBody)
	if err != nil || resp.StatusCode != http.StatusOK || json.Unmarshal(raw, result) != nil {
		return ErrUnknown
	}
	return nil
}

// QueryPayment 核对原单号、渠道商户、方式及交易金额后返回收款事实。
func (a *epayAdapter) QueryPayment(ctx context.Context, order string) (Payment, error) {
	if !orderNumber.MatchString(order) {
		return Payment{}, ErrRequest
	}
	var result struct {
		Code, Status epayValue
		Msg          string    `json:"msg"`
		PID          epayValue `json:"pid"`
		Order        string    `json:"out_trade_no"`
		Trade        string    `json:"trade_no"`
		Method       string    `json:"type"`
		TradeStatus  string    `json:"trade_status"`
		Money        epayValue `json:"money"`
		EndTime      string    `json:"endtime"`
	}
	query := url.Values{"act": {"order"}, "pid": {a.pid}, "key": {a.key}, "out_trade_no": {order}}
	if err := a.callGet(ctx, "/api.php", query, &result); err != nil {
		return Payment{}, ErrUnknown
	}
	if result.Code != "1" {
		if isEpayCredentialError(result.Code, result.Msg) {
			return Payment{}, ErrCredentials
		}
		if isEpayOrderNotFound(result.Code, result.Msg) {
			return Payment{State: PaymentNotFound, OrderNo: order}, nil
		}
		return Payment{}, ErrUnknown
	}
	if result.Order != order || string(result.PID) != a.pid {
		return Payment{}, ErrMismatch
	}
	switch result.Status {
	case "0":
		state := PaymentPending
		if result.TradeStatus == "TRADE_CLOSED" || result.TradeStatus == "TRADE_FAILED" {
			state = PaymentClosed
		}
		return Payment{State: state, OrderNo: order}, nil
	case "1":
		return a.payment(order, result.Trade, result.Method, string(result.Money), parsedTime(result.EndTime, time.DateTime))
	default:
		return Payment{}, ErrUnknown
	}
}

func (a *epayAdapter) payment(order, trade, method, money string, paidAt time.Time) (Payment, error) {
	switch method {
	case "alipay":
		method = Alipay
	case "wxpay":
		method = WeChat
	default:
		return Payment{}, ErrMismatch
	}
	fen, err := yuanToFen(money)
	p := Payment{State: PaymentPaid, OrderNo: order, TradeNo: trade, MerchantRef: a.pid, AppRef: a.app,
		AmountFen: fen, Currency: CNY, PaidAt: paidAt, Method: method}
	if err != nil || !validPayment(p) {
		return Payment{}, ErrMismatch
	}
	return p, nil
}

// VerifyPaymentNotice 验证易支付 V1 通知签名并核对原商户。
func (a *epayAdapter) VerifyPaymentNotice(_ context.Context, n Notice) (Payment, error) {
	if _, err := formNotice(n); err != nil {
		return Payment{}, err
	}
	fields, _ := url.ParseQuery(string(n.Body))
	for name, values := range fields {
		if strings.ContainsAny(name, "&=") || strings.Contains(values[0], "&") {
			return Payment{}, ErrSignature
		}
	}
	signature := strings.ToLower(fields.Get("sign"))
	if fields.Get("sign_type") != "MD5" || subtle.ConstantTimeCompare([]byte(signature), []byte(epaySign(fields, a.key))) != 1 {
		return Payment{}, ErrSignature
	}
	if fields.Get("pid") != a.pid || fields.Get("trade_status") != "TRADE_SUCCESS" {
		return Payment{}, ErrMismatch
	}
	return a.payment(fields.Get("out_trade_no"), fields.Get("trade_no"), fields.Get("type"), fields.Get("money"), time.Now().UTC())
}

// AcknowledgePayment 返回易支付要求的通知应答。
func (a *epayAdapter) AcknowledgePayment(persisted bool) Acknowledgement {
	return PaymentAcknowledgement(Epay, persisted)
}

// ClosePayment 保留尚无确定关单结果的原单以供后续核对。
func (a *epayAdapter) ClosePayment(context.Context, string) (PaymentState, error) {
	return PaymentPending, nil
}

// Refund 返回通用 V1 退款能力未配置。
func (a *epayAdapter) Refund(context.Context, RefundRequest) (Refund, error) {
	return Refund{}, ErrUnsupported
}

// QueryRefund 返回通用 V1 退款查询能力未配置。
func (a *epayAdapter) QueryRefund(context.Context, RefundRequest) (Refund, error) {
	return Refund{}, ErrUnsupported
}

// TradeBill 返回易支付 V1 无通用账单接口。
func (a *epayAdapter) TradeBill(context.Context, time.Time) ([]byte, error) {
	return nil, ErrUnsupported
}

func normalizeEpayMsg(msg string) string {
	return strings.Trim(strings.ToLower(strings.TrimSpace(msg)), "！!。.,，:：;；")
}

func isEpayCredentialError(code epayValue, msg string) bool {
	if code == "1" {
		return false
	}
	normalized := normalizeEpayMsg(msg)
	if normalized == "" {
		return false
	}
	for _, token := range []string{
		"key校验失败", "key错误", "密钥错误",
		"商户不存在", "商户pid不存在", "pid不存在", "商户id不存在",
		"invalid key", "invalid pid",
	} {
		if strings.Contains(normalized, token) {
			return true
		}
	}
	return false
}

func isEpayOrderNotFound(code epayValue, msg string) bool {
	if code == "1" {
		return false
	}
	switch normalizeEpayMsg(msg) {
	case "订单不存在", "订单号不存在", "订单编号不存在", "该订单不存在", "该订单号不存在",
		"未找到该订单", "查无此订单", "查无此单", "没有找到该订单", "订单未找到",
		"order not found", "order does not exist", "order not exist", "trade not exist":
		return true
	default:
		return false
	}
}
