// Package channel 验证易支付 V2（EPAY_V2）标准 RSA2 协议、时间窗防重放与全部接口契约。
package channel

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func fixtureEpayV2Merchant(t *testing.T, pkcs8 bool) (Merchant, *rsa.PrivateKey, *rsa.PublicKey) {
	t.Helper()
	merchantKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	platformKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	var privPEM string
	if pkcs8 {
		der, err := x509.MarshalPKCS8PrivateKey(merchantKey)
		require.NoError(t, err)
		privPEM = string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
	} else {
		privPEM = string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(merchantKey)}))
	}
	pubDER, err := x509.MarshalPKIXPublicKey(&platformKey.PublicKey)
	require.NoError(t, err)
	pubPEM := string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: pubDER}))
	m := Merchant{
		Provider:    EpayV2,
		MerchantRef: "1001",
		AppRef:      "app-v2-digest",
		GatewayURL:  "https://v2.example.com/epay/",
		Fields: map[string]string{
			"private_key": privPEM,
			"public_key":  pubPEM,
		},
	}
	return m, platformKey, &merchantKey.PublicKey
}

func signEpayV2JSON(t *testing.T, platformKey *rsa.PrivateKey, payload map[string]any, ts time.Time) string {
	t.Helper()
	out := make(map[string]any, len(payload)+3)
	for k, v := range payload {
		out[k] = v
	}
	out["timestamp"] = strconv.FormatInt(ts.Unix(), 10)
	out["sign_type"] = "RSA"

	flat := make(map[string]string, len(out))
	for k, v := range out {
		if m, ok := v.(map[string]any); ok {
			for dk, dv := range m {
				flat[dk] = fmt.Sprint(dv)
			}
			continue
		}
		if v != nil {
			flat[k] = fmt.Sprint(v)
		}
	}
	sig, err := epayV2Sign(platformKey, flat)
	require.NoError(t, err)
	out["sign"] = sig
	raw, err := json.Marshal(out)
	require.NoError(t, err)
	return string(raw)
}

func verifyEpayV2RequestForm(t *testing.T, r *http.Request, merchantPub *rsa.PublicKey) url.Values {
	t.Helper()
	require.Equal(t, http.MethodPost, r.Method)
	require.Equal(t, "application/x-www-form-urlencoded", r.Header.Get("Content-Type"))
	raw, err := io.ReadAll(r.Body)
	require.NoError(t, err)
	form, err := url.ParseQuery(string(raw))
	require.NoError(t, err)
	require.Equal(t, "RSA", form.Get("sign_type"))
	require.True(t, validEpayV2Timestamp(form.Get("timestamp"), time.Now().UTC()))
	params := make(map[string]string, len(form))
	for k := range form {
		params[k] = form.Get(k)
	}
	require.True(t, verifyRSA(merchantPub, crypto.SHA256, epayV2SignContent(params), form.Get("sign")))
	return form
}

// TestEpayV2SigningAndTimestamp 验证 ASCII 排序待签串规则、PKCS#1/PKCS#8 私钥与 ±300 秒时间窗。
func TestEpayV2SigningAndTimestamp(t *testing.T) {
	// 待签串必须保留 "0"、跳过 ""/"sign"/"sign_type"、不做 URL 编码且不拼密钥。
	content := epayV2SignContent(map[string]string{
		"sign":       "ignored",
		"sign_type":  "RSA",
		"empty":      "",
		"code":       "0",
		"status":     "0",
		"notify_url": "https://gw.example.com/notify?a=1&b=2",
		"name":       "积分充值 100",
		"pid":        "1001",
	})
	require.Equal(t, "code=0&name=积分充值 100&notify_url=https://gw.example.com/notify?a=1&b=2&pid=1001&status=0", content)

	// PKCS#1 与 PKCS#8 均通过 ValidateCredentials 并正常加签。
	for _, pkcs8 := range []bool{false, true} {
		m, _, merchantPub := fixtureEpayV2Merchant(t, pkcs8)
		require.NoError(t, ValidateCredentials(EpayV2, m.MerchantRef, m.AppRef, m.Fields))
		a, err := newEpayV2(m, nil)
		require.NoError(t, err)
		form, err := a.signRequest(map[string]string{"out_trade_no": "ORD_1", "money": "1.20"})
		require.NoError(t, err)
		require.Equal(t, "RSA", form.Get("sign_type"))
		require.Len(t, form.Get("timestamp"), 10)
		params := map[string]string{}
		for k := range form {
			params[k] = form.Get(k)
		}
		require.True(t, verifyRSA(merchantPub, crypto.SHA256, epayV2SignContent(params), form.Get("sign")))
	}

	now := time.Unix(1796543210, 0).UTC()
	require.True(t, validEpayV2Timestamp(strconv.FormatInt(now.Unix(), 10), now))
	require.True(t, validEpayV2Timestamp(strconv.FormatInt(now.Add(-300*time.Second).Unix(), 10), now))
	require.True(t, validEpayV2Timestamp(strconv.FormatInt(now.Add(300*time.Second).Unix(), 10), now))
	require.False(t, validEpayV2Timestamp(strconv.FormatInt(now.Add(-301*time.Second).Unix(), 10), now))
	require.False(t, validEpayV2Timestamp(strconv.FormatInt(now.Add(301*time.Second).Unix(), 10), now))
	require.False(t, validEpayV2Timestamp("", now))
	require.False(t, validEpayV2Timestamp("1796543210000", now))
	require.False(t, validEpayV2Timestamp("+1796543210", now))
	require.False(t, validEpayV2Timestamp("abcdefghij", now))
}

// TestEpayV2Checkout 验证 /api/pay/create 下单、终端/pay_type 映射、data 包装响应与安全拒签。
func TestEpayV2Checkout(t *testing.T) {
	m, platformKey, merchantPub := fixtureEpayV2Merchant(t, false)
	var respStatus int
	var respBody string
	var lastForm url.Values
	factory := newFactory(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		require.Equal(t, "v2.example.com", r.URL.Host)
		require.Equal(t, "/epay/api/pay/create", r.URL.Path)
		lastForm = verifyEpayV2RequestForm(t, r, merchantPub)
		return fixtureResponse(respStatus, respBody), nil
	}))
	adapter, err := factory.New(m)
	require.NoError(t, err)

	req := CheckoutRequest{
		OrderNo: "ORD_100", Method: Alipay, Terminal: Desktop, Subject: "积分充值", AmountFen: 1234,
		NotifyURL: "https://gw.example.com/notify", ReturnURL: "https://shop.example.com/paid",
		ExpiresAt: time.Now().Add(15 * time.Minute), ClientIP: "203.0.113.10",
	}

	// 1. 桌面端 qrcode -> method=web, Kind=QR。
	respStatus = http.StatusOK
	respBody = signEpayV2JSON(t, platformKey, map[string]any{
		"code": 0, "msg": "ok", "pid": "1001", "out_trade_no": "ORD_100",
		"trade_no": "V2T100", "pay_type": "qrcode", "pay_info": "https://qr.alipay.com/bax0001",
	}, time.Now().UTC())
	out, err := adapter.Checkout(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, Checkout{State: PaymentPending, Kind: "QR", Value: "https://qr.alipay.com/bax0001"}, out)
	require.Equal(t, "web", lastForm.Get("method"))
	require.Equal(t, "alipay", lastForm.Get("type"))
	require.Equal(t, "12.34", lastForm.Get("money"))
	require.Equal(t, "203.0.113.10", lastForm.Get("clientip"))

	// 2. 移动端 jump/urlscheme/html -> method=jump, type=wxpay, Kind=REDIRECT。
	mobileReq := req
	mobileReq.Method = WeChat
	mobileReq.Terminal = Mobile
	for _, payType := range []string{"jump", "urlscheme", "html"} {
		respBody = signEpayV2JSON(t, platformKey, map[string]any{
			"code": 0, "pay_type": payType, "pay_info": "https://cashier.example.com/pay/100",
		}, time.Now().UTC())
		out, err := adapter.Checkout(t.Context(), mobileReq)
		require.NoError(t, err, payType)
		require.Equal(t, "jump", lastForm.Get("method"))
		require.Equal(t, "wxpay", lastForm.Get("type"))
		require.Equal(t, Checkout{State: PaymentPending, Kind: "REDIRECT", Value: "https://cashier.example.com/pay/100"}, out)
	}

	// 3. 兼容 data 包装响应（顶层签合并字段与 data 内部签）。
	respBody = signEpayV2JSON(t, platformKey, map[string]any{
		"code": 0, "msg": "ok",
		"data": map[string]any{"pay_type": "qrcode", "pay_info": "weixin://wxpay/v2-wrapped"},
	}, time.Now().UTC())
	out, err = adapter.Checkout(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, Checkout{State: PaymentPending, Kind: "QR", Value: "weixin://wxpay/v2-wrapped"}, out)

	innerData := map[string]string{
		"pay_type":  "jump",
		"pay_info":  "https://cashier.example.com/inner",
		"timestamp": strconv.FormatInt(time.Now().UTC().Unix(), 10),
		"sign_type": "RSA",
	}
	innerSig, err := epayV2Sign(platformKey, innerData)
	require.NoError(t, err)
	innerData["sign"] = innerSig
	wrappedInner, err := json.Marshal(map[string]any{"code": 0, "msg": "ok", "data": innerData})
	require.NoError(t, err)
	respBody = string(wrappedInner)
	out, err = adapter.Checkout(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, Checkout{State: PaymentPending, Kind: "REDIRECT", Value: "https://cashier.example.com/inner"}, out)

	// 4. 非安全 URL / 控制字符 / 篡改签名 / 过期时间戳 / 缺签名均被拒绝。
	for _, bad := range []struct {
		payType, payInfo string
	}{
		{payType: "jump", payInfo: "http://insecure.example.com/pay"},
		{payType: "jump", payInfo: "javascript:alert(1)"},
		{payType: "jump", payInfo: "https://evil.example.com:8443/pay"},
		{payType: "jump", payInfo: `https://evil.example.com/pay\evil`},
		{payType: "html", payInfo: "<form action='https://evil.example.com'></form>"},
		{payType: "qrcode", payInfo: "weixin://qr\ninject"},
	} {
		respBody = signEpayV2JSON(t, platformKey, map[string]any{
			"code": 0, "pay_type": bad.payType, "pay_info": bad.payInfo,
		}, time.Now().UTC())
		_, err := adapter.Checkout(t.Context(), req)
		require.ErrorIs(t, err, ErrUnknown, bad.payInfo)
	}

	// 响应超 ±300s 时间窗 -> ErrSignature。
	respBody = signEpayV2JSON(t, platformKey, map[string]any{
		"code": 0, "pay_type": "qrcode", "pay_info": "weixin://wxpay/stale",
	}, time.Now().UTC().Add(-301*time.Second))
	_, err = adapter.Checkout(t.Context(), req)
	require.ErrorIs(t, err, ErrSignature)

	// 响应篡改字段 -> ErrSignature。
	validJSON := signEpayV2JSON(t, platformKey, map[string]any{
		"code": 0, "pay_type": "qrcode", "pay_info": "weixin://wxpay/original",
	}, time.Now().UTC())
	respBody = strings.ReplaceAll(validJSON, "original", "tampered")
	_, err = adapter.Checkout(t.Context(), req)
	require.ErrorIs(t, err, ErrSignature)

	// code==0 缺失签名 -> ErrSignature。
	respBody = fmt.Sprintf(`{"code":0,"pay_type":"qrcode","pay_info":"weixin://wxpay/unsigned","timestamp":"%d"}`, time.Now().UTC().Unix())
	_, err = adapter.Checkout(t.Context(), req)
	require.ErrorIs(t, err, ErrSignature)

	// 订单号不匹配 -> ErrMismatch。
	respBody = signEpayV2JSON(t, platformKey, map[string]any{
		"code": 0, "out_trade_no": "OTHER", "pay_type": "qrcode", "pay_info": "weixin://wxpay/ok",
	}, time.Now().UTC())
	_, err = adapter.Checkout(t.Context(), req)
	require.ErrorIs(t, err, ErrMismatch)
}

// TestEpayV2QueryAndClosePayment 验证 /api/pay/query 状态映射与 /api/pay/close 404 平滑降级。
func TestEpayV2QueryAndClosePayment(t *testing.T) {
	m, platformKey, merchantPub := fixtureEpayV2Merchant(t, true)
	var respStatus int
	var respBody string
	factory := newFactory(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		verifyEpayV2RequestForm(t, r, merchantPub)
		return fixtureResponse(respStatus, respBody), nil
	}))
	adapter, err := factory.New(m)
	require.NoError(t, err)

	// QueryPayment: status 0 / 1 / 2 / 3 / TRADE_CLOSED / NOT_FOUND。
	respStatus = http.StatusOK
	respBody = signEpayV2JSON(t, platformKey, map[string]any{
		"code": 0, "pid": "1001", "out_trade_no": "ORD_1", "status": 0,
	}, time.Now().UTC())
	p, err := adapter.QueryPayment(t.Context(), "ORD_1")
	require.NoError(t, err)
	require.Equal(t, PaymentPending, p.State)

	respBody = signEpayV2JSON(t, platformKey, map[string]any{
		"code": 0, "pid": "1001", "out_trade_no": "ORD_1", "trade_no": "T1",
		"type": "wxpay", "money": "12.34", "status": 1, "endtime": "2026-12-01 09:25:00",
	}, time.Now().UTC())
	p, err = adapter.QueryPayment(t.Context(), "ORD_1")
	require.NoError(t, err)
	require.Equal(t, PaymentPaid, p.State)
	require.False(t, p.HasRefund)
	require.Equal(t, WeChat, p.Method)
	require.EqualValues(t, 1234, p.AmountFen)
	require.Equal(t, "2026-12-01T01:25:00Z", p.PaidAt.Format(time.RFC3339))

	respBody = signEpayV2JSON(t, platformKey, map[string]any{
		"code": 0, "pid": "1001", "out_trade_no": "ORD_1", "trade_no": "T1",
		"type": "alipay", "money": "12.34", "status": 2, "endtime": "2026-12-01 09:25:00",
	}, time.Now().UTC())
	p, err = adapter.QueryPayment(t.Context(), "ORD_1")
	require.NoError(t, err)
	require.Equal(t, PaymentPaid, p.State)
	require.True(t, p.HasRefund)
	require.Equal(t, Alipay, p.Method)

	for _, closedPayload := range []map[string]any{
		{"code": 0, "pid": "1001", "out_trade_no": "ORD_1", "status": 3},
		{"code": 0, "pid": "1001", "out_trade_no": "ORD_1", "status": 0, "trade_status": "TRADE_CLOSED"},
	} {
		respBody = signEpayV2JSON(t, platformKey, closedPayload, time.Now().UTC())
		p, err = adapter.QueryPayment(t.Context(), "ORD_1")
		require.NoError(t, err)
		require.Equal(t, PaymentClosed, p.State)
	}

	// 兼容只读探针：code=-1 与 code=1 的订单不存在均映射为 PaymentNotFound。
	for _, nf := range []string{
		`{"code":-1,"msg":"订单不存在"}`,
		`{"code":1,"msg":"订单不存在！"}`,
		`{"code":-1,"msg":"Order not found"}`,
	} {
		respBody = nf
		p, err = adapter.QueryPayment(t.Context(), "PROBE123456")
		require.NoError(t, err, nf)
		require.Equal(t, PaymentNotFound, p.State)
		require.Equal(t, "PROBE123456", p.OrderNo)
	}

	// V2 错误响应携带签名错误/凭据错误（包括 code=1）准确分类。
	respBody = `{"code":1,"msg":"商户不存在"}`
	_, err = adapter.QueryPayment(t.Context(), "ORD_1")
	require.ErrorIs(t, err, ErrCredentials)

	respBody = `{"code":-1,"msg":"签名校验失败"}`
	_, err = adapter.QueryPayment(t.Context(), "ORD_1")
	require.ErrorIs(t, err, ErrSignature)

	// 错误响应若带非法签名必须返回 ErrSignature。
	respBody = fmt.Sprintf(`{"code":-1,"msg":"订单不存在","timestamp":"%d","sign":"bad-sig"}`, time.Now().UTC().Unix())
	_, err = adapter.QueryPayment(t.Context(), "ORD_1")
	require.ErrorIs(t, err, ErrSignature)

	// ClosePayment: 成功关单、订单不存在、HTTP 404 平滑降级与上游明确不支持关单平滑降级。
	respStatus = http.StatusOK
	respBody = signEpayV2JSON(t, platformKey, map[string]any{
		"code": 0, "pid": "1001", "out_trade_no": "ORD_1",
	}, time.Now().UTC())
	st, err := adapter.ClosePayment(t.Context(), "ORD_1")
	require.NoError(t, err)
	require.Equal(t, PaymentClosed, st)

	respBody = `{"code":-1,"msg":"订单不存在"}`
	st, err = adapter.ClosePayment(t.Context(), "ORD_1")
	require.NoError(t, err)
	require.Equal(t, PaymentNotFound, st)

	respStatus, respBody = http.StatusNotFound, "<html>404 Not Found</html>"
	st, err = adapter.ClosePayment(t.Context(), "ORD_1")
	require.NoError(t, err)
	require.Equal(t, PaymentPending, st)

	respStatus, respBody = http.StatusOK, `{"code":-1,"msg":"该网关不支持关单"}`
	st, err = adapter.ClosePayment(t.Context(), "ORD_1")
	require.NoError(t, err)
	require.Equal(t, PaymentPending, st)

	respStatus, respBody = http.StatusOK, `{"code":1,"msg":"接口未实现"}`
	st, err = adapter.ClosePayment(t.Context(), "ORD_1")
	require.NoError(t, err)
	require.Equal(t, PaymentPending, st)

	respStatus, respBody = http.StatusInternalServerError, "server error"
	st, err = adapter.ClosePayment(t.Context(), "ORD_1")
	require.ErrorIs(t, err, ErrUnknown)
	require.Equal(t, PaymentUnknown, st)
}

// TestEpayV2VerifyPaymentNotice 验证 GET/POST 异步通知验签、±300s 防重放、防走私与应答格式。
func TestEpayV2VerifyPaymentNotice(t *testing.T) {
	m, platformKey, _ := fixtureEpayV2Merchant(t, false)
	adapter, err := newEpayV2(m, nil)
	require.NoError(t, err)

	makeNotice := func(params map[string]string, signWith *rsa.PrivateKey) Notice {
		t.Helper()
		copied := make(map[string]string, len(params)+1)
		for k, v := range params {
			copied[k] = v
		}
		if signWith != nil {
			sig, err := epayV2Sign(signWith, copied)
			require.NoError(t, err)
			copied["sign"] = sig
		}
		values := make(url.Values, len(copied))
		for k, v := range copied {
			values.Set(k, v)
		}
		return Notice{
			Header: http.Header{"Content-Type": {"application/x-www-form-urlencoded; charset=utf-8"}},
			Body:   []byte(values.Encode()),
		}
	}

	base := map[string]string{
		"pid":          "1001",
		"trade_no":     "V2T200",
		"out_trade_no": "ORD_200",
		"type":         "alipay",
		"name":         "积分充值",
		"money":        "9.90",
		"trade_status": "TRADE_SUCCESS",
		"param":        "",
		"timestamp":    strconv.FormatInt(time.Now().UTC().Unix(), 10),
		"sign_type":    "RSA",
	}
	n := makeNotice(base, platformKey)
	got, err := adapter.VerifyPaymentNotice(t.Context(), n)
	require.NoError(t, err)
	require.Equal(t, PaymentPaid, got.State)
	require.Equal(t, "ORD_200", got.OrderNo)
	require.Equal(t, "V2T200", got.TradeNo)
	require.Equal(t, Alipay, got.Method)
	require.EqualValues(t, 990, got.AmountFen)
	require.Equal(t, CNY, got.Currency)
	require.False(t, got.PaidAt.IsZero())
	require.Equal(t, "success", string(adapter.AcknowledgePayment(true).Body))
	require.Equal(t, "failure", string(adapter.AcknowledgePayment(false).Body))

	// 带 endtime 时正确解析为 UTC。
	withEndTime := make(map[string]string, len(base)+1)
	for k, v := range base {
		withEndTime[k] = v
	}
	withEndTime["endtime"] = "2026-12-01 10:30:00"
	got, err = adapter.VerifyPaymentNotice(t.Context(), makeNotice(withEndTime, platformKey))
	require.NoError(t, err)
	require.Equal(t, "2026-12-01T02:30:00Z", got.PaidAt.Format(time.RFC3339))

	// 篡改金额 -> ErrSignature。
	tampered := makeNotice(base, platformKey)
	tampered.Body = []byte(strings.ReplaceAll(string(tampered.Body), "money=9.90", "money=0.01"))
	_, err = adapter.VerifyPaymentNotice(t.Context(), tampered)
	require.ErrorIs(t, err, ErrSignature)

	// 错误公钥签发 -> ErrSignature。
	wrongKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	_, err = adapter.VerifyPaymentNotice(t.Context(), makeNotice(base, wrongKey))
	require.ErrorIs(t, err, ErrSignature)

	// ±300s 超窗 -> ErrSignature。
	for _, drift := range []time.Duration{-301 * time.Second, 301 * time.Second} {
		drifted := make(map[string]string, len(base))
		for k, v := range base {
			drifted[k] = v
		}
		drifted["timestamp"] = strconv.FormatInt(time.Now().UTC().Add(drift).Unix(), 10)
		_, err = adapter.VerifyPaymentNotice(t.Context(), makeNotice(drifted, platformKey))
		require.ErrorIs(t, err, ErrSignature, drift)
	}

	// 错误 sign_type -> ErrSignature。
	badType := make(map[string]string, len(base))
	for k, v := range base {
		badType[k] = v
	}
	badType["sign_type"] = "MD5"
	_, err = adapter.VerifyPaymentNotice(t.Context(), makeNotice(badType, platformKey))
	require.ErrorIs(t, err, ErrSignature)

	// 表单走私（重复键、值含 &、键含 =）-> ErrSignature。
	dupNotice := n
	dupNotice.Body = append(append([]byte{}, n.Body...), []byte("&money=0.01")...)
	_, err = adapter.VerifyPaymentNotice(t.Context(), dupNotice)
	require.ErrorIs(t, err, ErrSignature)

	_, err = adapter.VerifyPaymentNotice(t.Context(), Notice{
		Header: http.Header{"Content-Type": {"application/x-www-form-urlencoded"}},
		Body:   []byte("a%3Db=1&sign_type=RSA&sign=dummy"),
	})
	require.ErrorIs(t, err, ErrSignature)

	smuggledVal := make(map[string]string, len(base))
	for k, v := range base {
		smuggledVal[k] = v
	}
	smuggledVal["name"] = "x&money=0.01"
	_, err = adapter.VerifyPaymentNotice(t.Context(), makeNotice(smuggledVal, platformKey))
	require.ErrorIs(t, err, ErrSignature)

	// pid 不一致或 trade_status 非 TRADE_SUCCESS -> ErrMismatch。
	wrongPID := make(map[string]string, len(base))
	for k, v := range base {
		wrongPID[k] = v
	}
	wrongPID["pid"] = "9999"
	_, err = adapter.VerifyPaymentNotice(t.Context(), makeNotice(wrongPID, platformKey))
	require.ErrorIs(t, err, ErrMismatch)

	wrongStatus := make(map[string]string, len(base))
	for k, v := range base {
		wrongStatus[k] = v
	}
	wrongStatus["trade_status"] = "WAIT_BUYER_PAY"
	_, err = adapter.VerifyPaymentNotice(t.Context(), makeNotice(wrongStatus, platformKey))
	require.ErrorIs(t, err, ErrMismatch)
}

// TestEpayV2RefundAndQueryRefund 验证 /api/pay/refund、/api/pay/refundquery 与 TradeBill。
func TestEpayV2RefundAndQueryRefund(t *testing.T) {
	m, platformKey, merchantPub := fixtureEpayV2Merchant(t, false)
	var respStatus int
	var respBody string
	var lastPath string
	var lastForm url.Values
	factory := newFactory(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		lastPath = r.URL.Path
		lastForm = verifyEpayV2RequestForm(t, r, merchantPub)
		return fixtureResponse(respStatus, respBody), nil
	}))
	adapter, err := factory.New(m)
	require.NoError(t, err)

	req := RefundRequest{
		OrderNo: "ORD_300", TradeNo: "V2T300", RefundNo: "REF_300", Reason: "买家申请", AmountFen: 1234,
	}

	// 1. Refund 同步成功（含 status=1 与缺省 status=""，支持 money 与 refund_money）。
	respStatus = http.StatusOK
	respBody = signEpayV2JSON(t, platformKey, map[string]any{
		"code": 0, "pid": "1001", "out_trade_no": "ORD_300", "trade_no": "V2T300",
		"out_refund_no": "REF_300", "refund_no": "RF20261205001", "money": "12.34",
		"status": 1, "success_time": "2026-12-01 12:00:00",
	}, time.Now().UTC())
	got, err := adapter.Refund(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, "/epay/api/pay/refund", lastPath)
	require.Equal(t, "REF_300", lastForm.Get("out_refund_no"))
	require.Equal(t, "ORD_300", lastForm.Get("out_trade_no"))
	require.Equal(t, "V2T300", lastForm.Get("trade_no"))
	require.Equal(t, "12.34", lastForm.Get("money"))
	require.Equal(t, "买家申请", lastForm.Get("reason"))
	require.Equal(t, RefundSucceeded, got.State)
	require.Equal(t, "RF20261205001", got.ChannelNumber)
	require.EqualValues(t, 1234, got.AmountFen)
	require.Equal(t, "2026-12-01T04:00:00Z", got.RefundedAt.Format(time.RFC3339))

	// 同步无 status 且无时间字段时兜底当前 UTC，兼容 refund_money 字段。
	respBody = signEpayV2JSON(t, platformKey, map[string]any{
		"code": 0, "out_refund_no": "REF_300", "refund_no": "RF20261205002", "refund_money": "12.34",
	}, time.Now().UTC())
	got, err = adapter.Refund(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, RefundSucceeded, got.State)
	require.False(t, got.RefundedAt.IsZero())

	// Refund 处理中（status=2）与失败（status=0）。
	respBody = signEpayV2JSON(t, platformKey, map[string]any{
		"code": 0, "out_refund_no": "REF_300", "refund_no": "RF20261205003", "money": "12.34", "status": 2,
	}, time.Now().UTC())
	got, err = adapter.Refund(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, RefundPending, got.State)

	respBody = signEpayV2JSON(t, platformKey, map[string]any{
		"code": 0, "out_refund_no": "REF_300", "money": "12.34", "status": 0,
	}, time.Now().UTC())
	got, err = adapter.Refund(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, RefundFailed, got.State)

	// Refund 确定性拒绝 -> RefundFailed；余额不足/系统繁忙/已退款 -> ErrUnknown。
	respBody = `{"code":-1,"msg":"未开启订单退款API"}`
	got, err = adapter.Refund(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, RefundFailed, got.State)

	for _, retryable := range []string{"商户余额不足", "系统繁忙", "该订单已退款"} {
		respBody = fmt.Sprintf(`{"code":-1,"msg":%q}`, retryable)
		got, err = adapter.Refund(t.Context(), req)
		require.ErrorIs(t, err, ErrUnknown, retryable)
		require.Equal(t, RefundUnknown, got.State)
	}

	// Refund 金额或退款号不匹配 -> ErrMismatch。
	respBody = signEpayV2JSON(t, platformKey, map[string]any{
		"code": 0, "out_refund_no": "REF_300", "refund_no": "RF1", "money": "1.00", "status": 1,
	}, time.Now().UTC())
	_, err = adapter.Refund(t.Context(), req)
	require.ErrorIs(t, err, ErrMismatch)

	respBody = signEpayV2JSON(t, platformKey, map[string]any{
		"code": 0, "out_refund_no": "REF_OTHER", "refund_no": "RF1", "money": "12.34", "status": 1,
	}, time.Now().UTC())
	_, err = adapter.Refund(t.Context(), req)
	require.ErrorIs(t, err, ErrMismatch)

	// 2. QueryRefund: NotFound / Succeeded(1) / Failed(0) / Pending(2) / 签名错误。
	for _, nf := range []string{`{"code":-1,"msg":"退款单不存在"}`, `{"code":1,"msg":"refund not found"}`} {
		respBody = nf
		got, err = adapter.QueryRefund(t.Context(), req)
		require.NoError(t, err, nf)
		require.Equal(t, "/epay/api/pay/refundquery", lastPath)
		require.Equal(t, "REF_300", lastForm.Get("out_refund_no"))
		require.Equal(t, RefundNotFound, got.State)
		require.Equal(t, "ORD_300", got.OrderNo)
		require.Equal(t, "REF_300", got.RefundNo)
	}

	respBody = signEpayV2JSON(t, platformKey, map[string]any{
		"code": 0, "out_refund_no": "REF_300", "refund_no": "RF20261205009",
		"money": "12.34", "status": 1, "addtime": "2026-12-01 13:00:00",
	}, time.Now().UTC())
	got, err = adapter.QueryRefund(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, RefundSucceeded, got.State)
	require.Equal(t, "RF20261205009", got.ChannelNumber)
	require.Equal(t, "2026-12-01T05:00:00Z", got.RefundedAt.Format(time.RFC3339))

	respBody = signEpayV2JSON(t, platformKey, map[string]any{
		"code": 0, "out_refund_no": "REF_300", "money": "12.34", "status": 0,
	}, time.Now().UTC())
	got, err = adapter.QueryRefund(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, RefundFailed, got.State)

	respBody = signEpayV2JSON(t, platformKey, map[string]any{
		"code": 0, "out_refund_no": "REF_300", "money": "12.34", "status": 2,
	}, time.Now().UTC())
	got, err = adapter.QueryRefund(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, RefundPending, got.State)

	respBody = strings.ReplaceAll(signEpayV2JSON(t, platformKey, map[string]any{
		"code": 0, "out_refund_no": "REF_300", "refund_no": "RF1", "money": "12.34", "status": 1,
	}, time.Now().UTC()), "RF1", "RF2")
	_, err = adapter.QueryRefund(t.Context(), req)
	require.ErrorIs(t, err, ErrSignature)

	// 3. TradeBill 返回 ErrUnsupported。
	bill, err := adapter.TradeBill(t.Context(), time.Now())
	require.Nil(t, bill)
	require.ErrorIs(t, err, ErrUnsupported)
}

// TestEpayV2TransportAndCircuitBreaker 验证 EPAY_V2 复用 epayClient 按主机隔离熔断并禁止重定向。
func TestEpayV2TransportAndCircuitBreaker(t *testing.T) {
	m, _, _ := fixtureEpayV2Merchant(t, false)
	var badHits, goodHits, redirectHits atomic.Int32
	factory := newFactory(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		switch r.URL.Host {
		case "bad-v2.example.com":
			badHits.Add(1)
			return fixtureResponse(http.StatusServiceUnavailable, "down"), nil
		case "good-v2.example.com":
			goodHits.Add(1)
			return fixtureResponse(http.StatusOK, `{"code":-1,"msg":"订单不存在"}`), nil
		case "redir-v2.example.com":
			redirectHits.Add(1)
			resp := fixtureResponse(http.StatusFound, "")
			resp.Header.Set("Location", "https://evil.example.com/steal")
			return resp, nil
		default:
			t.Fatalf("非预期主机 %q", r.URL.Host)
			return nil, nil
		}
	}))

	// 非法网关被 NormalizeEpayGateway 拒绝。
	badGW := m
	badGW.GatewayURL = "https://127.0.0.1"
	_, err := factory.New(badGW)
	require.ErrorIs(t, err, ErrCredentials)

	mBad := m
	mBad.GatewayURL = "https://BAD-V2.Example.com/api/"
	badAdapter, err := factory.New(mBad)
	require.NoError(t, err)

	mGood := m
	mGood.GatewayURL = "https://good-v2.example.com/api"
	goodAdapter, err := factory.New(mGood)
	require.NoError(t, err)

	mRedir := m
	mRedir.GatewayURL = "https://redir-v2.example.com/api"
	redirAdapter, err := factory.New(mRedir)
	require.NoError(t, err)

	for range 5 {
		_, err := badAdapter.QueryPayment(t.Context(), "ORD_1")
		require.ErrorIs(t, err, ErrUnknown)
	}
	require.EqualValues(t, 5, badHits.Load())

	// 第 6 次请求被主机熔断器拦截，不触达传输层；其他主机不受影响。
	_, err = badAdapter.QueryPayment(t.Context(), "ORD_1")
	require.ErrorIs(t, err, ErrUnknown)
	require.EqualValues(t, 5, badHits.Load())

	p, err := goodAdapter.QueryPayment(t.Context(), "ORD_1")
	require.NoError(t, err)
	require.Equal(t, PaymentNotFound, p.State)
	require.EqualValues(t, 1, goodHits.Load())

	// 禁止自动跟随 302 重定向。
	_, err = redirAdapter.QueryPayment(t.Context(), "ORD_1")
	require.ErrorIs(t, err, ErrUnknown)
	require.EqualValues(t, 1, redirectHits.Load())
}
