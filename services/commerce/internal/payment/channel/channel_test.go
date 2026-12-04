// Package channel 验证协议签名、状态转换、金额精度和商户边界。
package channel

import (
	"crypto"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha1"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-pay/gopay"
	"github.com/stretchr/testify/require"
)

func fixtureMerchant(t *testing.T, provider string) (Merchant, *rsa.PrivateKey) {
	t.Helper()
	merchantKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	platformKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	pub, err := x509.MarshalPKIXPublicKey(&platformKey.PublicKey)
	require.NoError(t, err)
	m := Merchant{Provider: provider, MerchantRef: "fixture-seller", AppRef: "fixture-app", Fields: map[string]string{
		"private_key": string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(merchantKey)})),
		"public_key":  string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: pub})),
	}}
	if provider == WeChat {
		m.Fields["merchant_serial"] = "merchant-fixture"
		m.Fields["platform_serial"] = "PUB_KEY_ID_fixture"
		m.Fields["api_v3_key"] = "0123456789abcdef0123456789abcdef"
	}
	if provider == Alipay {
		m.Fields["wap_enabled"] = "true"
	}
	return m, platformKey
}

func fixtureSignature(t *testing.T, k *rsa.PrivateKey, hash crypto.Hash, data string) string {
	t.Helper()
	h := hash.New()
	_, err := io.WriteString(h, data)
	require.NoError(t, err)
	s, err := rsa.SignPKCS1v15(rand.Reader, k, hash, h.Sum(nil))
	require.NoError(t, err)
	return base64.StdEncoding.EncodeToString(s)
}

func fixtureResponse(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: make(http.Header),
		Body: io.NopCloser(strings.NewReader(body))}
}

func fixtureForm(k gopay.BodyMap) Notice {
	return Notice{Header: http.Header{"Content-Type": {"application/x-www-form-urlencoded"}}, Body: []byte(k.EncodeURLParams())}
}

func fixtureCheckout(method, terminal string) CheckoutRequest {
	return CheckoutRequest{OrderNo: "PAY_fixture", Subject: "积分充值", Method: method, Terminal: terminal,
		AmountFen: 1234, ExpiresAt: time.Now().Add(15 * time.Minute), NotifyURL: "https://example.test/payments/notify/1",
		ReturnURL: "https://example.test/payments/result?id=12345"}
}

func fixtureRefund() RefundRequest {
	return RefundRequest{OrderNo: "PAY_fixture", TradeNo: "trade-fixture", RefundNo: "REF_fixture", Reason: "test",
		AmountFen: 1234}
}

// TestAlipayChannel 验证支付宝网页签名、收款通知、查单、退款及对账下载。
func TestAlipayChannel(t *testing.T) {
	m, k := fixtureMerchant(t, Alipay)
	var failMode string
	var calls int
	f := newFactory(roundTripFunc(func(req *http.Request) (*http.Response, error) {
		calls++
		if req.URL.Host == "dwbillcenter.alipay.com" {
			require.Equal(t, "/billDownload", req.URL.Path)
			return fixtureResponse(http.StatusOK, "test-bill"), nil
		}
		require.Equal(t, "openapi.alipay.com", req.URL.Host)
		require.NoError(t, req.ParseForm())
		method := req.Form.Get("method")
		key := strings.ReplaceAll(method, ".", "_") + "_response"
		var payload string
		switch method {
		case "alipay.trade.query":
			switch failMode {
			case "missing":
				payload = `{"code":"40004","sub_code":"ACQ.TRADE_NOT_EXIST"}`
			case "unknown":
				return fixtureResponse(http.StatusBadGateway, "upstream trace"), nil
			default:
				payload = `{"code":"10000","trade_status":"TRADE_SUCCESS","out_trade_no":"PAY_fixture","trade_no":"trade-fixture","total_amount":"12.34","send_pay_date":"2026-12-01 09:25:00"}`
			}
		case "alipay.trade.close":
			payload = `{"code":"10000","out_trade_no":"PAY_fixture","trade_no":"trade-fixture"}`
		case "alipay.trade.refund":
			require.Contains(t, req.Form.Get("biz_content"), `"refund_amount":"12.34"`)
			payload = `{"code":"10000","out_trade_no":"PAY_fixture","trade_no":"trade-fixture","refund_fee":"12.34","gmt_refund_pay":"2026-12-01 12:00:00","fund_change":"Y"}`
		case "alipay.trade.fastpay.refund.query":
			payload = `{"code":"10000","out_trade_no":"PAY_fixture","trade_no":"trade-fixture","out_request_no":"REF_fixture","refund_amount":"12.34","refund_status":"REFUND_SUCCESS","gmt_refund_pay":"2026-12-01 12:00:00"}`
		case "alipay.data.dataservice.bill.downloadurl.query":
			payload = `{"code":"10000","bill_download_url":"https://dwbillcenter.alipay.com/billDownload?token=test"}`
		default:
			t.Errorf("未预期的支付宝接口 %q", method)
			return fixtureResponse(http.StatusBadRequest, ""), nil
		}
		sign := fixtureSignature(t, k, crypto.SHA256, payload)
		if failMode == "bad-signature" {
			sign = "invalid-signature"
		}
		return fixtureResponse(http.StatusOK, fmt.Sprintf(`{%q:%s,"sign":%q}`, key, payload, sign)), nil
	}))
	adapter, err := f.New(m)
	require.NoError(t, err)
	for terminal, method := range map[string]string{Desktop: "alipay.trade.page.pay", Mobile: "alipay.trade.wap.pay"} {
		result, err := adapter.Checkout(t.Context(), fixtureCheckout(Alipay, terminal))
		require.NoError(t, err)
		require.Equal(t, "REDIRECT", result.Kind)
		u, err := url.Parse(result.Value)
		require.NoError(t, err)
		require.Equal(t, method, u.Query().Get("method"))
		require.Contains(t, u.Query().Get("biz_content"), `"total_amount":"12.34"`)
	}
	require.Zero(t, calls)
	got, err := adapter.QueryPayment(t.Context(), "PAY_fixture")
	require.NoError(t, err)
	require.Equal(t, PaymentPaid, got.State)
	require.EqualValues(t, 1234, got.AmountFen)
	require.Equal(t, "2026-12-01T01:25:00Z", got.PaidAt.Format(time.RFC3339))
	failMode = "missing"
	got, err = adapter.QueryPayment(t.Context(), "PAY_fixture")
	require.NoError(t, err)
	require.Equal(t, PaymentNotFound, got.State)
	failMode = "unknown"
	_, err = adapter.QueryPayment(t.Context(), "PAY_fixture")
	require.ErrorIs(t, err, ErrUnknown)
	failMode = "bad-signature"
	_, err = adapter.QueryPayment(t.Context(), "PAY_fixture")
	require.ErrorIs(t, err, ErrSignature)
	failMode = ""
	state, err := adapter.ClosePayment(t.Context(), "PAY_fixture")
	require.NoError(t, err)
	require.Equal(t, PaymentClosed, state)
	r, err := adapter.Refund(t.Context(), fixtureRefund())
	require.NoError(t, err)
	require.Equal(t, RefundSucceeded, r.State)
	r, err = adapter.QueryRefund(t.Context(), fixtureRefund())
	require.NoError(t, err)
	require.Equal(t, RefundSucceeded, r.State)
	bill, err := adapter.TradeBill(t.Context(), time.Now())
	require.NoError(t, err)
	require.Equal(t, "test-bill", string(bill))
	b := gopay.BodyMap{"app_id": m.AppRef, "seller_id": m.MerchantRef, "out_trade_no": "PAY_fixture", "trade_no": "trade-fixture",
		"trade_status": "TRADE_SUCCESS", "total_amount": "12.34", "gmt_payment": "2026-12-01 09:25:00"}
	b.Set("sign", fixtureSignature(t, k, crypto.SHA256, b.EncodeAliPaySignParams()))
	b.Set("sign_type", "RSA2")
	verified, err := adapter.VerifyPaymentNotice(t.Context(), fixtureForm(b))
	require.NoError(t, err)
	require.Equal(t, got.OrderNo, verified.OrderNo)
	require.EqualValues(t, 1234, verified.AmountFen)
	other := m
	other.MerchantRef = "different-merchant"
	otherAdapter, err := f.New(other)
	require.NoError(t, err)
	_, err = otherAdapter.VerifyPaymentNotice(t.Context(), fixtureForm(b))
	require.ErrorIs(t, err, ErrMismatch)
	b.Set("total_amount", "12.35")
	_, err = adapter.VerifyPaymentNotice(t.Context(), fixtureForm(b))
	require.ErrorIs(t, err, ErrSignature)
	require.Equal(t, "success", string(adapter.AcknowledgePayment(true).Body))
	delete(m.Fields, "wap_enabled")
	withoutWAP, err := f.New(m)
	require.NoError(t, err)
	_, err = withoutWAP.Checkout(t.Context(), fixtureCheckout(Alipay, Mobile))
	require.ErrorIs(t, err, ErrUnsupported)
}

func weChatHeader(t *testing.T, k *rsa.PrivateKey, serial, body string, ts time.Time) http.Header {
	t.Helper()
	timeText := strconv.FormatInt(ts.Unix(), 10)
	const nonce = "fixture-nonce"
	h := make(http.Header)
	h.Set("Content-Type", "application/json")
	h.Set("Wechatpay-Serial", serial)
	h.Set("Wechatpay-Nonce", nonce)
	h.Set("Wechatpay-Timestamp", timeText)
	h.Set("Wechatpay-Signature", fixtureSignature(t, k, crypto.SHA256, timeText+"\n"+nonce+"\n"+body+"\n"))
	return h
}

func encryptedWeChatNotice(t *testing.T, secret, decoded string) string {
	t.Helper()
	block, err := aes.NewCipher([]byte(secret))
	require.NoError(t, err)
	gcm, err := cipher.NewGCM(block)
	require.NoError(t, err)
	const nonce, additional = "123456789012", "transaction"
	raw := gcm.Seal(nil, []byte(nonce), []byte(decoded), []byte(additional))
	encrypted := base64.StdEncoding.EncodeToString(raw)
	return fmt.Sprintf(`{"event_type":"TRANSACTION.SUCCESS","resource":{"algorithm":"AEAD_AES_256_GCM","nonce":%q,"associated_data":%q,"ciphertext":%q}}`, nonce, additional, encrypted)
}

// TestWeChatChannel 验证 Native 下单、API v3 应答验签和加密通知。
func TestWeChatChannel(t *testing.T) {
	m, k := fixtureMerchant(t, WeChat)
	const pay = `{"appid":"fixture-app","mchid":"fixture-seller","out_trade_no":"PAY_fixture","trade_state":"SUCCESS","trade_type":"NATIVE","transaction_id":"trade-fixture","amount":{"total":1234,"currency":"CNY"},"success_time":"2026-12-01T09:25:00+08:00"}`
	const refund = `{"out_trade_no":"PAY_fixture","transaction_id":"trade-fixture","out_refund_no":"REF_fixture","refund_id":"refund-fixture","status":"SUCCESS","success_time":"2026-12-01T10:25:00+08:00","amount":{"total":1234,"refund":1234,"currency":"CNY"}}`
	var mode string
	f := newFactory(roundTripFunc(func(req *http.Request) (*http.Response, error) {
		require.Equal(t, "api.mch.weixin.qq.com", req.URL.Host)
		status := http.StatusOK
		var body string
		switch req.URL.Path {
		case "/v3/pay/transactions/native":
			var payload struct{ Amount struct{ Total int } }
			require.NoError(t, json.NewDecoder(req.Body).Decode(&payload))
			require.Equal(t, 1234, payload.Amount.Total)
			body = `{"code_url":"weixin://wxpay/bizpayurl?pr=fixture"}`
		case "/v3/pay/transactions/out-trade-no/PAY_fixture":
			body = pay
			switch mode {
			case "missing":
				status, body = http.StatusNotFound, `{"code":"ORDER_NOT_EXIST"}`
			case "unknown":
				status, body = http.StatusServiceUnavailable, `{"code":"SYSTEM_ERROR"}`
			case "bad-signature":
				return fixtureResponse(http.StatusOK, pay), nil
			}
		case "/v3/pay/transactions/out-trade-no/PAY_fixture/close":
			status = http.StatusNoContent
		case "/v3/refund/domestic/refunds", "/v3/refund/domestic/refunds/REF_fixture":
			body = refund
			if mode == "closed" {
				body = strings.ReplaceAll(body, "SUCCESS", "CLOSED")
			}
		case "/v3/bill/tradebill":
			hash := sha1.Sum([]byte("trade-bill"))
			body = fmt.Sprintf(`{"download_url":"https://api.mch.weixin.qq.com/v3/billdownload/file?token=test","hash_type":"SHA1","hash_value":%q}`, hex.EncodeToString(hash[:]))
		case "/v3/billdownload/file":
			return fixtureResponse(http.StatusOK, "trade-bill"), nil
		default:
			t.Errorf("未预期的微信接口 %q", req.URL.Path)
			return fixtureResponse(http.StatusBadRequest, ""), nil
		}
		resp := fixtureResponse(status, body)
		resp.Header = weChatHeader(t, k, m.Fields["platform_serial"], body, time.Now())
		return resp, nil
	}))
	a, err := f.New(m)
	require.NoError(t, err)
	checkout, err := a.Checkout(t.Context(), fixtureCheckout(WeChat, Desktop))
	require.NoError(t, err)
	require.Equal(t, "QR", checkout.Kind)
	_, err = a.Checkout(t.Context(), fixtureCheckout(WeChat, Mobile))
	require.ErrorIs(t, err, ErrUnsupported)
	p, err := a.QueryPayment(t.Context(), "PAY_fixture")
	require.NoError(t, err)
	require.EqualValues(t, 1234, p.AmountFen)
	require.Equal(t, PaymentPaid, p.State)
	mode = "missing"
	p, err = a.QueryPayment(t.Context(), "PAY_fixture")
	require.NoError(t, err)
	require.Equal(t, PaymentNotFound, p.State)
	mode = "unknown"
	_, err = a.QueryPayment(t.Context(), "PAY_fixture")
	require.ErrorIs(t, err, ErrUnknown)
	mode = "bad-signature"
	_, err = a.QueryPayment(t.Context(), "PAY_fixture")
	require.ErrorIs(t, err, ErrSignature)
	mode = ""
	s, err := a.ClosePayment(t.Context(), "PAY_fixture")
	require.NoError(t, err)
	require.Equal(t, PaymentClosed, s)
	r, err := a.Refund(t.Context(), fixtureRefund())
	require.NoError(t, err)
	require.Equal(t, RefundPending, r.State)
	r, err = a.QueryRefund(t.Context(), fixtureRefund())
	require.NoError(t, err)
	require.Equal(t, RefundSucceeded, r.State)
	mode = "closed"
	r, err = a.QueryRefund(t.Context(), fixtureRefund())
	require.NoError(t, err)
	require.Equal(t, RefundFailed, r.State)
	bill, err := a.TradeBill(t.Context(), time.Now())
	require.NoError(t, err)
	require.Equal(t, "trade-bill", string(bill))
	raw := encryptedWeChatNotice(t, m.Fields["api_v3_key"], pay)
	notice := Notice{Header: weChatHeader(t, k, m.Fields["platform_serial"], raw, time.Now()), Body: []byte(raw)}
	p, err = a.VerifyPaymentNotice(t.Context(), notice)
	require.NoError(t, err)
	require.Equal(t, PaymentPaid, p.State)
	require.EqualValues(t, 1234, p.AmountFen)
	notice.Body = append(notice.Body, ' ')
	_, err = a.VerifyPaymentNotice(t.Context(), notice)
	require.ErrorIs(t, err, ErrSignature)
	require.Equal(t, http.StatusNoContent, a.AcknowledgePayment(true).Status)
}

// TestAllinpayChannel 验证收银宝 v11、扫码方式、交易结果和签名错误。
func TestAllinpayChannel(t *testing.T) {
	m, k := fixtureMerchant(t, Allinpay)
	var mode string
	f := newFactory(roundTripFunc(func(req *http.Request) (*http.Response, error) {
		require.Equal(t, "vsp.allinpay.com", req.URL.Host)
		require.NoError(t, req.ParseForm())
		require.Equal(t, "11", req.Form.Get("version"))
		result := gopay.BodyMap{"cusid": m.MerchantRef, "appid": m.AppRef, "retcode": "SUCCESS", "signtype": "RSA", "trxstatus": "0000"}
		switch req.URL.Path {
		case "/apiweb/unitorder/pay":
			require.Contains(t, []string{"A01", "W01"}, req.Form.Get("paytype"))
			require.Equal(t, "1234", req.Form.Get("trxamt"))
			result.Set("reqsn", "PAY_fixture").Set("payinfo", "https://fixture.example.test/pay")
		case "/apiweb/tranx/query":
			if mode == "unknown" {
				return fixtureResponse(http.StatusBadGateway, "sensitive trace"), nil
			}
			result.Set("reqsn", req.Form.Get("reqsn")).Set("trxamt", "1234").Set("fintime", "20261201092500")
			if req.Form.Get("reqsn") == "REF_fixture" {
				result.Set("trxid", "refund-fixture")
			} else {
				result.Set("trxid", "trade-fixture").Set("initamt", "1234")
			}
			if mode == "closed" {
				result.Set("trxstatus", "3051")
			}
		case "/apiweb/tranx/close":
			require.Equal(t, "PAY_fixture", req.Form.Get("oldreqsn"))
		case "/apiweb/tranx/refund":
			require.Equal(t, "trade-fixture", req.Form.Get("oldtrxid"))
			require.Equal(t, "1234", req.Form.Get("trxamt"))
			result.Set("reqsn", "REF_fixture").Set("trxid", "refund-fixture")
		default:
			t.Errorf("未预期的通联接口 %q", req.URL.Path)
			return fixtureResponse(http.StatusBadRequest, ""), nil
		}
		sign := fixtureSignature(t, k, crypto.SHA1, result.EncodeAliPaySignParams())
		if mode == "bad-signature" {
			sign = "invalid-signature"
		}
		result.Set("sign", sign)
		return fixtureResponse(http.StatusOK, result.JsonBody()), nil
	}))
	a, err := f.New(m)
	require.NoError(t, err)
	for _, method := range []string{Alipay, WeChat} {
		c, err := a.Checkout(t.Context(), fixtureCheckout(method, Desktop))
		require.NoError(t, err)
		require.Equal(t, PaymentPending, c.State)
		require.Equal(t, "QR", c.Kind)
	}
	_, err = a.Checkout(t.Context(), fixtureCheckout(Alipay, Mobile))
	require.ErrorIs(t, err, ErrUnsupported)
	p, err := a.QueryPayment(t.Context(), "PAY_fixture")
	require.NoError(t, err)
	require.Equal(t, PaymentPaid, p.State)
	require.EqualValues(t, 1234, p.AmountFen)
	mode = "unknown"
	_, err = a.QueryPayment(t.Context(), "PAY_fixture")
	require.ErrorIs(t, err, ErrUnknown)
	mode = "bad-signature"
	_, err = a.QueryPayment(t.Context(), "PAY_fixture")
	require.ErrorIs(t, err, ErrSignature)
	mode = ""
	s, err := a.ClosePayment(t.Context(), "PAY_fixture")
	require.NoError(t, err)
	require.Equal(t, PaymentClosed, s)
	r, err := a.Refund(t.Context(), fixtureRefund())
	require.NoError(t, err)
	require.Equal(t, RefundPending, r.State)
	r, err = a.QueryRefund(t.Context(), fixtureRefund())
	require.NoError(t, err)
	require.Equal(t, RefundSucceeded, r.State)
	mode = "closed"
	r, err = a.QueryRefund(t.Context(), fixtureRefund())
	require.NoError(t, err)
	require.Equal(t, RefundFailed, r.State)
	fields := gopay.BodyMap{"cusid": m.MerchantRef, "appid": m.AppRef, "cusorderid": "PAY_fixture",
		"initamt": "1234", "trxid": "trade-fixture", "paytime": "20261201092500", "trxstatus": "0000", "signtype": "RSA"}
	fields.Set("sign", fixtureSignature(t, k, crypto.SHA1, fields.EncodeAliPaySignParams()))
	p, err = a.VerifyPaymentNotice(t.Context(), fixtureForm(fields))
	require.NoError(t, err)
	require.Equal(t, PaymentPaid, p.State)
	require.EqualValues(t, 1234, p.AmountFen)
	fields.Set("cusorderid", "another-order")
	_, err = a.VerifyPaymentNotice(t.Context(), fixtureForm(fields))
	require.ErrorIs(t, err, ErrSignature)
	_, err = a.TradeBill(t.Context(), time.Now())
	require.ErrorIs(t, err, ErrUnsupported)
}

// TestFixedPaymentSignature 验证独立生成的固定验签样例。
func TestFixedPaymentSignature(t *testing.T) {
	const pub = `-----BEGIN PUBLIC KEY-----
MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEA10IQfYZn7/rfnixPlqz6
pzdzg4K2ebcSg+A9Nq/L+F7mwM8lIR9i0VXv5ebzTgoEO4jvN+jDM7Cq1TjAaBYv
c0BWra9QxgRxwcqJFD5b2dgkTRwW1Y5vLBiXdkOr4wgObuqT7LSN28kuYYvlNrGA
nN9tJDjnQRwpxwTROlIgzO0m55KC8SWKOra/b5N8iF7pFQ0YNkH4AIsIh0pHlx+7
Ssn2fiGiVooOavcBshTslizgOJpzKl+TlXjsuNbn1h7lIkcm0xKY3nn9MRy8VwfT
qmFq3bUT/HNLoCtaz3vBn8DRXyqdvWx/IgmraytUPHF9O0smeREYz4tDZU99ppi3
pQIDAQAB
-----END PUBLIC KEY-----`
	const data = "app_id=fixture-app&out_trade_no=PAY_fixture&seller_id=fixture-seller&total_amount=12.34"
	const signature = "p8xXvz8Ta7pGgZKrXenS/tvi8k5nbJVPC7jH6kipxr5dcA0n+pnNXhpAFg5OzxOWa7COEBLmWO7PH1OHMhezZA1FN/Ku5dHNyQzK4ZnSe3yVCQUDDgiR/PIqBS9wzKA2XoxlluTqVzVIFs/VwcEpy7XUc62KG63MtVmwjdcoGQYJAykevFE49AkOX2+Z+RF0NuRjI7JmLYEcreIw61u+GoTMDfNxrIiG/Tq//lCu4RjnRe9/Xwxj7Ef/MyWMorgb7BqxtZRwwHgUUqRxF7r0Jb/csma1ZhgMj4xKe6wv/EtNWjlVn4cIFutGkwPVKYrEXurGD60VCrqODgnzFxgFDA=="
	key := publicKey(pub)
	require.NotNil(t, key)
	require.True(t, verifyRSA(key, crypto.SHA256, data, signature))
	require.False(t, verifyRSA(key, crypto.SHA256, data+" ", signature))
}

// TestPaymentIntegerPrecision 校验整数分转换和溢出处理。
func TestPaymentIntegerPrecision(t *testing.T) {
	for _, n := range []int64{1, 1234, 9007199254740993, math.MaxInt64} {
		actual, err := yuanToFen(fenToYuan(n))
		require.NoError(t, err)
		require.Equal(t, n, actual)
	}
	for _, malformed := range []string{"1.005", "92233720368547758.08", "1e5", "-12", "+12", "0", "1.", ".01"} {
		_, err := yuanToFen(malformed)
		require.ErrorIs(t, err, ErrMismatch)
	}
}
