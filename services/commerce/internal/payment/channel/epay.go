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
	trimmed := strings.TrimSpace(raw)
	if len(raw) <= 512 && trimmed != "" {
		if cached, ok := epayGatewayCache.get(trimmed); ok {
			return cached, nil
		}
	}
	u, ok := secureURL(trimmed)
	if !ok || len(raw) > 512 || u.ForceQuery || u.RawQuery != "" || u.Opaque != "" ||
		strings.ContainsAny(raw, "#\\") || strings.Contains(u.Host, ":") ||
		!strings.Contains(u.Hostname(), ".") || strings.HasSuffix(u.Hostname(), ".") {
		return "", ErrCredentials
	}
	if _, err := netip.ParseAddr(u.Hostname()); err == nil {
		return "", ErrCredentials
	}
	u.Host = strings.ToLower(u.Host)
	normalized := strings.TrimRight(u.String(), "/")
	if len(raw) <= 512 && trimmed != "" {
		epayGatewayCache.put(trimmed, normalized)
	}
	return normalized, nil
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
	if result.Status == "2" || isEpayRefundedTradeStatus(result.TradeStatus) {
		p, err := a.payment(order, result.Trade, result.Method, string(result.Money), parsedTime(result.EndTime, time.DateTime))
		if err != nil {
			return Payment{}, err
		}
		p.HasRefund = true
		return p, nil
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

// Refund 调用易支付 V1 标准退款接口（POST /api.php?act=refund），仅在确定性未执行拒绝时返回 RefundFailed。
func (a *epayAdapter) Refund(ctx context.Context, req RefundRequest) (Refund, error) {
	if err := validateRefund(req); err != nil {
		return Refund{State: RefundUnknown}, err
	}
	fields := url.Values{
		"pid":          {a.pid},
		"key":          {a.key},
		"out_trade_no": {req.OrderNo},
		"money":        {fenToYuan(req.AmountFen)},
	}
	if req.TradeNo != "" {
		fields.Set("trade_no", req.TradeNo)
	}
	var result struct {
		Code epayValue `json:"code"`
		Msg  string    `json:"msg"`
	}
	if err := a.call(ctx, "/api.php?act=refund", fields, &result); err != nil {
		return Refund{State: RefundUnknown}, ErrUnknown
	}
	if result.Code == "1" {
		return Refund{
			State:      RefundSucceeded,
			OrderNo:    req.OrderNo,
			TradeNo:    req.TradeNo,
			RefundNo:   req.RefundNo,
			AmountFen:  req.AmountFen,
			Currency:   CNY,
			RefundedAt: time.Now().UTC(),
		}, nil
	}
	if isEpayCredentialError(result.Code, result.Msg) || isEpayDeterministicRefundRejection(result.Msg) {
		return Refund{
			State:    RefundFailed,
			OrderNo:  req.OrderNo,
			TradeNo:  req.TradeNo,
			RefundNo: req.RefundNo,
		}, nil
	}
	return Refund{State: RefundUnknown}, ErrUnknown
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
	return isEpayCredentialMsg(msg)
}

func isEpayCredentialMsg(msg string) bool {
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
	return isEpayOrderNotFoundMsg(msg)
}

func isEpayOrderNotFoundMsg(msg string) bool {
	switch normalizeEpayMsg(msg) {
	case "订单不存在", "订单号不存在", "订单编号不存在", "该订单不存在", "该订单号不存在",
		"未找到该订单", "查无此订单", "查无此单", "没有找到该订单", "订单未找到",
		"order not found", "order does not exist", "order not exist", "trade not exist":
		return true
	default:
		return false
	}
}

func isEpayRefundedTradeStatus(tradeStatus string) bool {
	switch strings.ToUpper(strings.TrimSpace(tradeStatus)) {
	case "TRADE_REFUND", "REFUND", "REFUND_SUCCESS":
		return true
	default:
		return false
	}
}

func isEpayDeterministicRefundRejection(msg string) bool {
	normalized := normalizeEpayMsg(msg)
	if normalized == "" {
		return false
	}
	// 严防误放分：任何暗示已退款、重复退款、处理中、系统繁忙、超时或余额不足的提示均归类为 ErrUnknown。
	for _, ambiguous := range []string{
		"已退", "重复退", "退款中", "处理中", "繁忙", "超时", "余额不足",
		"already refund", "refunded", "duplicate", "processing", "timeout", "busy",
		"not enough", "insufficient",
	} {
		if strings.Contains(normalized, ambiguous) {
			return false
		}
	}
	// 1. 权限或退款 API 开关未开启
	for _, token := range []string{
		"未开启订单退款", "未开启退款", "退款api未开启", "未开通退款", "未开通订单退款", "不支持退款",
		"refund api disabled", "refund not enabled", "refund disabled", "refund not supported",
	} {
		if strings.Contains(normalized, token) {
			return true
		}
	}
	// 2. 订单不存在或未支付
	if isEpayOrderNotFound("", msg) {
		return true
	}
	for _, token := range []string{
		"订单不存在", "订单号不存在", "订单编号不存在", "未找到该订单", "查无此订单", "查无此单", "订单未找到",
		"订单未支付", "订单未付款", "未付款", "未支付",
		"order not found", "order does not exist", "order not exist", "trade not exist", "not paid", "unpaid",
	} {
		if strings.Contains(normalized, token) {
			return true
		}
	}
	// 3. 退款金额非法或超限
	if strings.Contains(normalized, "退款金额") || strings.Contains(normalized, "金额") {
		for _, qualifier := range []string{
			"大于", "超过", "超限", "超出", "有误", "错误", "非法", "无效", "不合法", "不能小于", "不能为0", "必须大于",
		} {
			if strings.Contains(normalized, qualifier) {
				return true
			}
		}
	}
	for _, token := range []string{
		"invalid money", "invalid amount", "amount exceeds", "money exceeds", "refund exceeds", "exceeds order",
	} {
		if strings.Contains(normalized, token) {
			return true
		}
	}
	return false
}
