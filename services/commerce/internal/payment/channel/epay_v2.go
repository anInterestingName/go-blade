// Package channel 支持使用 PID 与 RSA2 非对称签名的彩虹易支付 V2 标准接口。
package channel

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/go-blade/pkg/httpclient"
)

const epayV2TimestampWindow = 5 * time.Minute

type epayV2Adapter struct {
	pid, app, gateway string
	priv              *rsa.PrivateKey
	pub               *rsa.PublicKey
	client            *httpclient.Client
	now               func() time.Time
}

func newEpayV2(m Merchant, client *httpclient.Client) (*epayV2Adapter, error) {
	gateway, err := NormalizeEpayGateway(m.GatewayURL)
	if err != nil {
		return nil, err
	}
	priv := privateKey(m.Fields["private_key"])
	pub := publicKey(m.Fields["public_key"])
	if priv == nil || priv.N.BitLen() < 2048 || pub == nil || pub.N.BitLen() < 2048 {
		return nil, ErrCredentials
	}
	return &epayV2Adapter{
		pid:     m.MerchantRef,
		app:     m.AppRef,
		gateway: gateway,
		priv:    priv,
		pub:     pub,
		client:  client,
		now:     func() time.Time { return time.Now().UTC() },
	}, nil
}

func (a *epayV2Adapter) currentTime() time.Time {
	if a.now != nil {
		return a.now().UTC()
	}
	return time.Now().UTC()
}

// epayV2SignContent 构造 V2 标准待签串：剔除 sign、sign_type 与空串后按 ASCII 升序拼接 k=v&...（不做 URL 编码、不拼密钥）。
func epayV2SignContent(params map[string]string) string {
	keys := make([]string, 0, len(params))
	for k, v := range params {
		if k == "sign" || k == "sign_type" || v == "" {
			continue
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+"="+params[k])
	}
	return strings.Join(parts, "&")
}

func epayV2Sign(priv *rsa.PrivateKey, params map[string]string) (string, error) {
	sum := sha256.Sum256([]byte(epayV2SignContent(params)))
	sig, err := rsa.SignPKCS1v15(rand.Reader, priv, crypto.SHA256, sum[:])
	if err != nil {
		return "", ErrCredentials
	}
	return base64.StdEncoding.EncodeToString(sig), nil
}

func validEpayV2Timestamp(raw string, now time.Time) bool {
	if len(raw) != 10 || !digits.MatchString(raw) {
		return false
	}
	sec, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return false
	}
	delta := now.Unix() - sec
	if delta < 0 {
		delta = -delta
	}
	return delta <= int64(epayV2TimestampWindow/time.Second)
}

func (a *epayV2Adapter) verifyParams(params map[string]string, requireSignType bool) error {
	signType := params["sign_type"]
	if requireSignType {
		if signType != "RSA" {
			return ErrSignature
		}
	} else if signType != "" && signType != "RSA" {
		return ErrSignature
	}
	if !validEpayV2Timestamp(params["timestamp"], a.currentTime()) {
		return ErrSignature
	}
	sig := params["sign"]
	if sig == "" || !verifyRSA(a.pub, crypto.SHA256, epayV2SignContent(params), sig) {
		return ErrSignature
	}
	return nil
}

func (a *epayV2Adapter) signRequest(params map[string]string) (url.Values, error) {
	signed := make(map[string]string, len(params)+4)
	for k, v := range params {
		if v != "" {
			signed[k] = v
		}
	}
	signed["pid"] = a.pid
	signed["timestamp"] = strconv.FormatInt(a.currentTime().Unix(), 10)
	signed["sign_type"] = "RSA"
	delete(signed, "sign")
	sig, err := epayV2Sign(a.priv, signed)
	if err != nil {
		return nil, err
	}
	signed["sign"] = sig
	form := make(url.Values, len(signed))
	for k, v := range signed {
		form.Set(k, v)
	}
	return form, nil
}

func (a *epayV2Adapter) postRaw(ctx context.Context, path string, params map[string]string) (int, []byte, error) {
	form, err := a.signRequest(params)
	if err != nil {
		return 0, nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.gateway+path, strings.NewReader(form.Encode()))
	if err != nil {
		return 0, nil, ErrRequest
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := a.client.DoWithRoute(req, "/payment-channel")
	if err != nil {
		return 0, nil, ErrUnknown
	}
	raw, err := readChannelResponse(resp, maxChannelBody)
	if err != nil {
		return 0, nil, ErrUnknown
	}
	return resp.StatusCode, raw, nil
}

func jsonScalarString(v any) (string, bool) {
	switch x := v.(type) {
	case nil:
		return "", false
	case string:
		return x, true
	case json.Number:
		return x.String(), true
	case bool:
		return strconv.FormatBool(x), true
	default:
		return "", false
	}
}

func extractScalarMap(obj map[string]any) map[string]string {
	out := make(map[string]string, len(obj))
	for k, v := range obj {
		if s, ok := jsonScalarString(v); ok {
			out[k] = s
		}
	}
	return out
}

func (a *epayV2Adapter) parseResponse(raw []byte) (string, string, map[string]string, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var top map[string]any
	if err := dec.Decode(&top); err != nil || top == nil {
		return "", "", nil, ErrUnknown
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return "", "", nil, ErrUnknown
	}
	topParams := extractScalarMap(top)
	code := strings.TrimSpace(topParams["code"])
	if code == "" {
		return "", "", nil, ErrUnknown
	}
	msg := topParams["msg"]

	var dataParams map[string]string
	var mergedParams map[string]string
	if dataObj, ok := top["data"].(map[string]any); ok {
		dataParams = extractScalarMap(dataObj)
		mergedParams = make(map[string]string, len(topParams)+len(dataParams))
		for k, v := range topParams {
			mergedParams[k] = v
		}
		for k, v := range dataParams {
			if prev, exists := mergedParams[k]; exists && prev != v {
				return "", "", nil, ErrSignature
			}
			mergedParams[k] = v
		}
	}

	if code == "0" {
		if dataParams == nil {
			if err := a.verifyParams(topParams, false); err != nil {
				return "", "", nil, ErrSignature
			}
			return code, msg, topParams, nil
		}
		if topParams["sign"] != "" {
			if err := a.verifyParams(mergedParams, false); err != nil {
				return "", "", nil, ErrSignature
			}
			return code, msg, mergedParams, nil
		}
		if dataParams["sign"] != "" {
			if err := a.verifyParams(dataParams, false); err != nil {
				return "", "", nil, ErrSignature
			}
			return code, msg, dataParams, nil
		}
		return "", "", nil, ErrSignature
	}

	// 非 0 错误响应：若携带 sign 则强制校验签名与时间窗，若携带 timestamp 则校验时间窗。
	if topParams["sign"] != "" {
		target := topParams
		if mergedParams != nil {
			target = mergedParams
		}
		if err := a.verifyParams(target, false); err != nil {
			return "", "", nil, ErrSignature
		}
	} else if dataParams != nil && dataParams["sign"] != "" {
		if err := a.verifyParams(dataParams, false); err != nil {
			return "", "", nil, ErrSignature
		}
	} else if topParams["timestamp"] != "" {
		if !validEpayV2Timestamp(topParams["timestamp"], a.currentTime()) {
			return "", "", nil, ErrSignature
		}
	}
	return code, msg, topParams, nil
}

// Checkout 调用易支付 V2 统一下单接口（POST /api/pay/create）并返回扫码或安全跳转动作。
func (a *epayV2Adapter) Checkout(ctx context.Context, r CheckoutRequest) (Checkout, error) {
	if err := validateCheckout(EpayV2, r); err != nil {
		return Checkout{State: PaymentUnknown}, err
	}
	payMethod, terminalMethod := "alipay", "web"
	if r.Method == WeChat {
		payMethod = "wxpay"
	}
	if r.Terminal == Mobile {
		terminalMethod = "jump"
	}
	params := map[string]string{
		"method":       terminalMethod,
		"type":         payMethod,
		"out_trade_no": r.OrderNo,
		"notify_url":   r.NotifyURL,
		"name":         r.Subject,
		"money":        fenToYuan(r.AmountFen),
	}
	if r.ReturnURL != "" {
		params["return_url"] = r.ReturnURL
	}
	if ip, err := netip.ParseAddr(r.ClientIP); err == nil {
		params["clientip"] = ip.Unmap().String()
	}

	statusCode, raw, err := a.postRaw(ctx, "/api/pay/create", params)
	if err != nil || statusCode != http.StatusOK {
		return Checkout{State: PaymentUnknown}, ErrUnknown
	}
	code, msg, fields, err := a.parseResponse(raw)
	if err != nil {
		return Checkout{State: PaymentUnknown}, err
	}
	if code != "0" {
		if isEpayV2SignatureError(msg) {
			return Checkout{State: PaymentUnknown}, ErrSignature
		}
		if isEpayCredentialMsg(msg) {
			return Checkout{State: PaymentUnknown}, ErrCredentials
		}
		return Checkout{State: PaymentUnknown}, ErrUnknown
	}
	if outOrder := fields["out_trade_no"]; outOrder != "" && outOrder != r.OrderNo {
		return Checkout{State: PaymentUnknown}, ErrMismatch
	}
	if pid := fields["pid"]; pid != "" && pid != a.pid {
		return Checkout{State: PaymentUnknown}, ErrMismatch
	}
	payType := strings.ToLower(strings.TrimSpace(fields["pay_type"]))
	payInfo := fields["pay_info"]
	switch payType {
	case "qrcode":
		if payInfo != "" && len(payInfo) <= 4096 && !strings.ContainsAny(payInfo, "\r\n\x00") {
			return Checkout{State: PaymentPending, Kind: "QR", Value: payInfo}, nil
		}
	case "jump", "urlscheme", "html":
		if _, ok := secureURL(payInfo); ok && len(payInfo) <= 4096 && !strings.ContainsAny(payInfo, "\\\r\n\x00") {
			return Checkout{State: PaymentPending, Kind: "REDIRECT", Value: payInfo}, nil
		}
	}
	return Checkout{State: PaymentUnknown}, ErrUnknown
}

// QueryPayment 调用易支付 V2 查单接口（POST /api/pay/query）并校验响应签名、商户身份及交易金额。
func (a *epayV2Adapter) QueryPayment(ctx context.Context, order string) (Payment, error) {
	if !orderNumber.MatchString(order) {
		return Payment{State: PaymentUnknown}, ErrRequest
	}
	statusCode, raw, err := a.postRaw(ctx, "/api/pay/query", map[string]string{
		"out_trade_no": order,
	})
	if err != nil || statusCode != http.StatusOK {
		return Payment{State: PaymentUnknown}, ErrUnknown
	}
	code, msg, fields, err := a.parseResponse(raw)
	if err != nil {
		return Payment{State: PaymentUnknown}, err
	}
	if code != "0" {
		if isEpayV2SignatureError(msg) {
			return Payment{State: PaymentUnknown}, ErrSignature
		}
		if isEpayCredentialMsg(msg) {
			return Payment{State: PaymentUnknown}, ErrCredentials
		}
		if isEpayOrderNotFoundMsg(msg) {
			return Payment{State: PaymentNotFound, OrderNo: order}, nil
		}
		return Payment{State: PaymentUnknown}, ErrUnknown
	}
	if fields["out_trade_no"] != order || fields["pid"] != a.pid {
		return Payment{State: PaymentUnknown}, ErrMismatch
	}
	status := strings.TrimSpace(fields["status"])
	tradeStatus := strings.ToUpper(strings.TrimSpace(fields["trade_status"]))
	if status == "2" || isEpayRefundedTradeStatus(tradeStatus) {
		p, err := a.payment(order, fields["trade_no"], fields["type"], fields["money"], parseEpayV2Time(fields["endtime"], fields["paytime"]))
		if err != nil {
			return Payment{State: PaymentUnknown}, err
		}
		p.HasRefund = true
		return p, nil
	}
	if status == "3" || tradeStatus == "TRADE_CLOSED" || tradeStatus == "TRADE_FAILED" {
		return Payment{State: PaymentClosed, OrderNo: order}, nil
	}
	switch status {
	case "0":
		return Payment{State: PaymentPending, OrderNo: order}, nil
	case "1":
		return a.payment(order, fields["trade_no"], fields["type"], fields["money"], parseEpayV2Time(fields["endtime"], fields["paytime"]))
	default:
		return Payment{State: PaymentUnknown}, ErrUnknown
	}
}

// ClosePayment 调用易支付 V2 关单接口（POST /api/pay/close），对 404 或未实现关单的上游平滑降级。
func (a *epayV2Adapter) ClosePayment(ctx context.Context, order string) (PaymentState, error) {
	if !orderNumber.MatchString(order) {
		return PaymentUnknown, ErrRequest
	}
	statusCode, raw, err := a.postRaw(ctx, "/api/pay/close", map[string]string{
		"out_trade_no": order,
	})
	if err != nil {
		return PaymentUnknown, ErrUnknown
	}
	if statusCode == http.StatusNotFound || statusCode == http.StatusMethodNotAllowed || statusCode == http.StatusNotImplemented {
		return PaymentPending, nil
	}
	if statusCode != http.StatusOK {
		return PaymentUnknown, ErrUnknown
	}
	code, msg, fields, err := a.parseResponse(raw)
	if err != nil {
		return PaymentUnknown, err
	}
	if code != "0" {
		if isEpayV2SignatureError(msg) {
			return PaymentUnknown, ErrSignature
		}
		if isEpayCredentialMsg(msg) {
			return PaymentUnknown, ErrCredentials
		}
		if isEpayOrderNotFoundMsg(msg) {
			return PaymentNotFound, nil
		}
		if isEpayV2CloseUnsupported(msg) {
			return PaymentPending, nil
		}
		return PaymentUnknown, ErrUnknown
	}
	if outOrder := fields["out_trade_no"]; outOrder != "" && outOrder != order {
		return PaymentUnknown, ErrMismatch
	}
	if pid := fields["pid"]; pid != "" && pid != a.pid {
		return PaymentUnknown, ErrMismatch
	}
	return PaymentClosed, nil
}

// VerifyPaymentNotice 验证易支付 V2 异步通知的防走私表单、±300 秒时间窗、RSA 平台公钥签名与订单事实。
func (a *epayV2Adapter) VerifyPaymentNotice(_ context.Context, n Notice) (Payment, error) {
	bodyMap, err := formNotice(n)
	if err != nil {
		return Payment{State: PaymentUnknown}, ErrSignature
	}
	params := make(map[string]string, len(bodyMap))
	for k, v := range bodyMap {
		if s, ok := v.(string); ok {
			params[k] = s
		}
	}
	if err := a.verifyParams(params, true); err != nil {
		return Payment{State: PaymentUnknown}, ErrSignature
	}
	if params["pid"] != a.pid || params["trade_status"] != "TRADE_SUCCESS" {
		return Payment{State: PaymentUnknown}, ErrMismatch
	}
	paidAt := a.currentTime()
	if strings.TrimSpace(params["endtime"]) != "" || strings.TrimSpace(params["paytime"]) != "" {
		paidAt = parseEpayV2Time(params["endtime"], params["paytime"])
	}
	return a.payment(params["out_trade_no"], params["trade_no"], params["type"], params["money"], paidAt)
}

// AcknowledgePayment 返回易支付 V2 协议要求的通知应答。
func (a *epayV2Adapter) AcknowledgePayment(persisted bool) Acknowledgement {
	return PaymentAcknowledgement(EpayV2, persisted)
}

// Refund 调用易支付 V2 幂等退款接口（POST /api/pay/refund），传入 out_refund_no 防止重复出款。
func (a *epayV2Adapter) Refund(ctx context.Context, req RefundRequest) (Refund, error) {
	if err := validateRefund(req); err != nil {
		return Refund{State: RefundUnknown}, err
	}
	params := map[string]string{
		"out_trade_no":  req.OrderNo,
		"out_refund_no": req.RefundNo,
		"money":         fenToYuan(req.AmountFen),
	}
	if req.TradeNo != "" {
		params["trade_no"] = req.TradeNo
	}
	if req.Reason != "" {
		params["reason"] = req.Reason
	}

	statusCode, raw, err := a.postRaw(ctx, "/api/pay/refund", params)
	if err != nil || statusCode != http.StatusOK {
		return Refund{State: RefundUnknown}, ErrUnknown
	}
	code, msg, fields, err := a.parseResponse(raw)
	if err != nil {
		return Refund{State: RefundUnknown}, err
	}
	if code != "0" {
		if isEpayV2SignatureError(msg) {
			return Refund{State: RefundUnknown}, ErrSignature
		}
		if isEpayCredentialMsg(msg) || isEpayDeterministicRefundRejection(msg) {
			return Refund{
				State:    RefundFailed,
				OrderNo:  req.OrderNo,
				TradeNo:  req.TradeNo,
				RefundNo: req.RefundNo,
			}, nil
		}
		return Refund{State: RefundUnknown}, ErrUnknown
	}
	return a.parseRefundFact(req, fields, true)
}

// QueryRefund 调用易支付 V2 退款查询接口（POST /api/pay/refundquery）。
func (a *epayV2Adapter) QueryRefund(ctx context.Context, req RefundRequest) (Refund, error) {
	if err := validateRefund(req); err != nil {
		return Refund{State: RefundUnknown}, err
	}
	statusCode, raw, err := a.postRaw(ctx, "/api/pay/refundquery", map[string]string{
		"out_refund_no": req.RefundNo,
	})
	if err != nil || statusCode != http.StatusOK {
		return Refund{State: RefundUnknown}, ErrUnknown
	}
	code, msg, fields, err := a.parseResponse(raw)
	if err != nil {
		return Refund{State: RefundUnknown}, err
	}
	if code != "0" {
		if isEpayV2SignatureError(msg) {
			return Refund{State: RefundUnknown}, ErrSignature
		}
		if isEpayCredentialMsg(msg) {
			return Refund{State: RefundUnknown}, ErrCredentials
		}
		if isEpayV2RefundNotFound(msg) {
			return Refund{State: RefundNotFound, OrderNo: req.OrderNo, RefundNo: req.RefundNo}, nil
		}
		return Refund{State: RefundUnknown}, ErrUnknown
	}
	return a.parseRefundFact(req, fields, false)
}

// TradeBill 返回易支付 V2 无统一账单下载接口。
func (a *epayV2Adapter) TradeBill(context.Context, time.Time) ([]byte, error) {
	return nil, ErrUnsupported
}

func (a *epayV2Adapter) payment(order, trade, method, money string, paidAt time.Time) (Payment, error) {
	switch method {
	case "alipay":
		method = Alipay
	case "wxpay":
		method = WeChat
	default:
		return Payment{State: PaymentUnknown}, ErrMismatch
	}
	fen, err := yuanToFen(money)
	p := Payment{
		State:       PaymentPaid,
		OrderNo:     order,
		TradeNo:     trade,
		MerchantRef: a.pid,
		AppRef:      a.app,
		AmountFen:   fen,
		Currency:    CNY,
		PaidAt:      paidAt,
		Method:      method,
	}
	if err != nil || !validPayment(p) {
		return Payment{State: PaymentUnknown}, ErrMismatch
	}
	return p, nil
}

func (a *epayV2Adapter) parseRefundFact(req RefundRequest, fields map[string]string, allowSyncEmptyStatus bool) (Refund, error) {
	if pid := fields["pid"]; pid != "" && pid != a.pid {
		return Refund{State: RefundUnknown}, ErrMismatch
	}
	if outOrder := fields["out_trade_no"]; outOrder != "" && outOrder != req.OrderNo {
		return Refund{State: RefundUnknown}, ErrMismatch
	}
	if req.TradeNo != "" && fields["trade_no"] != "" && fields["trade_no"] != req.TradeNo {
		return Refund{State: RefundUnknown}, ErrMismatch
	}
	if fields["out_refund_no"] != req.RefundNo {
		return Refund{State: RefundUnknown}, ErrMismatch
	}
	amountFen, ok := epayV2RefundAmountFen(fields)
	if !ok || amountFen != req.AmountFen {
		return Refund{State: RefundUnknown}, ErrMismatch
	}
	channelNo := fields["refund_no"]
	if len(channelNo) > 128 || strings.TrimSpace(channelNo) != channelNo || strings.ContainsRune(channelNo, 0) {
		return Refund{State: RefundUnknown}, ErrMismatch
	}
	tradeNo := fields["trade_no"]
	if tradeNo == "" {
		tradeNo = req.TradeNo
	}
	status := strings.TrimSpace(fields["status"])
	var state RefundState
	var refundedAt time.Time
	switch {
	case status == "1" || (allowSyncEmptyStatus && status == ""):
		if channelNo == "" {
			return Refund{State: RefundUnknown}, ErrMismatch
		}
		parsedAt, valid := epayV2RefundTime(fields, a.currentTime())
		if !valid {
			return Refund{State: RefundUnknown}, ErrMismatch
		}
		state = RefundSucceeded
		refundedAt = parsedAt
	case status == "0":
		state = RefundFailed
	case status == "2":
		if allowSyncEmptyStatus && channelNo == "" {
			return Refund{State: RefundUnknown}, ErrMismatch
		}
		state = RefundPending
	default:
		return Refund{State: RefundUnknown}, ErrUnknown
	}
	return Refund{
		State:         state,
		OrderNo:       req.OrderNo,
		TradeNo:       tradeNo,
		RefundNo:      req.RefundNo,
		ChannelNumber: channelNo,
		AmountFen:     amountFen,
		Currency:      CNY,
		RefundedAt:    refundedAt,
	}, nil
}

func epayV2RefundAmountFen(fields map[string]string) (int64, bool) {
	refundMoney := strings.TrimSpace(fields["refund_money"])
	money := strings.TrimSpace(fields["money"])
	if refundMoney != "" && money != "" {
		rfFen, err1 := yuanToFen(refundMoney)
		mFen, err2 := yuanToFen(money)
		if err1 != nil || err2 != nil || rfFen != mFen {
			return 0, false
		}
		return rfFen, true
	}
	raw := refundMoney
	if raw == "" {
		raw = money
	}
	if raw == "" {
		return 0, false
	}
	fen, err := yuanToFen(raw)
	if err != nil {
		return 0, false
	}
	return fen, true
}

func parseEpayV2Time(candidates ...string) time.Time {
	for _, raw := range candidates {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		if t, err := time.ParseInLocation(time.DateTime, raw, chinaTime); err == nil {
			return t.UTC()
		}
		if t, err := time.Parse(time.RFC3339, raw); err == nil {
			return t.UTC()
		}
		if len(raw) == 10 && digits.MatchString(raw) {
			if sec, err := strconv.ParseInt(raw, 10, 64); err == nil && sec > 0 {
				return time.Unix(sec, 0).UTC()
			}
		}
	}
	return time.Time{}
}

func epayV2RefundTime(fields map[string]string, fallback time.Time) (time.Time, bool) {
	candidates := []string{fields["success_time"], fields["endtime"], fields["addtime"]}
	hasAny := false
	for _, c := range candidates {
		if strings.TrimSpace(c) != "" {
			hasAny = true
			break
		}
	}
	if !hasAny {
		return fallback.UTC(), true
	}
	parsed := parseEpayV2Time(candidates...)
	if parsed.IsZero() {
		return time.Time{}, false
	}
	return parsed, true
}

func isEpayV2SignatureError(msg string) bool {
	normalized := normalizeEpayMsg(msg)
	if normalized == "" {
		return false
	}
	for _, token := range []string{
		"签名错误", "签名校验失败", "签名验证失败", "验签失败", "签名无效", "签名不正确",
		"invalid sign", "signature error", "sign error", "sign invalid", "verify sign failed",
	} {
		if strings.Contains(normalized, token) {
			return true
		}
	}
	return false
}

func isEpayV2CloseUnsupported(msg string) bool {
	normalized := normalizeEpayMsg(msg)
	if normalized == "" {
		return false
	}
	for _, token := range []string{
		"不支持关单", "不支持关闭", "暂不支持关", "关单未实现", "接口不存在", "接口未实现", "未实现",
		"not supported", "not implemented", "method not found", "api not found", "action not found", "invalid action",
	} {
		if strings.Contains(normalized, token) {
			return true
		}
	}
	return false
}

func isEpayV2RefundNotFound(msg string) bool {
	if isEpayOrderNotFoundMsg(msg) {
		return true
	}
	normalized := normalizeEpayMsg(msg)
	if normalized == "" {
		return false
	}
	switch normalized {
	case "退款单不存在", "退款记录不存在", "退款订单不存在", "该退款单不存在", "该退款记录不存在",
		"未找到退款记录", "未找到该退款单", "查无此退款", "查无此退款单", "退款单未找到",
		"refund not found", "refund does not exist", "refund not exist", "record not found":
		return true
	default:
		return false
	}
}
