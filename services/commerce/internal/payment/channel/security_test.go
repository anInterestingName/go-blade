// Package channel 验证出站头脱敏、时区签名、重放防护、账单超限与负向凭据安全边界。
package channel

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha1"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
	"github.com/go-pay/gopay"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	oteltrace "go.opentelemetry.io/otel/trace"
)

// TestOutboundHeaderStripping 验证全部支付渠道出站请求均剥离内部租户与链路追踪头。
func TestOutboundHeaderStripping(t *testing.T) {
	prevProp := otel.GetTextMapPropagator()
	prevTP := otel.GetTracerProvider()
	holder, err := trace.InitTracer(trace.Config{ServiceName: "commerce-payment-test", Sampler: 1.0})
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = holder.Shutdown(t.Context())
		otel.SetTextMapPropagator(prevProp)
		otel.SetTracerProvider(prevTP)
	})

	// 构造携带租户、活跃 SpanContext 和 tracestate 的内部上下文。
	traceState, err := oteltrace.ParseTraceState("internal=secret-node")
	require.NoError(t, err)
	traceID, err := oteltrace.TraceIDFromHex("0123456789abcdef0123456789abcdef")
	require.NoError(t, err)
	spanID, err := oteltrace.SpanIDFromHex("0123456789abcdef")
	require.NoError(t, err)
	sc := oteltrace.NewSpanContext(oteltrace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: oteltrace.FlagsSampled,
		TraceState: traceState,
		Remote:     true,
	})
	ctx := oteltrace.ContextWithSpanContext(tenant.WithTenant(t.Context(), "secret-tenant"), sc)
	ctx, span := trace.StartSpan(ctx, "test-payment-outbound")
	defer span.End()

	// 确认在未经过 externalTransport 时，propagator 与上下文确实会产生内部头。
	probe := http.Header{}
	otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(probe))
	require.NotEmpty(t, probe.Get("traceparent"))
	require.NotEmpty(t, probe.Get("tracestate"))
	require.Equal(t, "secret-tenant", tenant.FromTenant(ctx))
	require.NotEmpty(t, trace.TraceIDFromContext(ctx))

	assertNoInternalHeaders := func(t *testing.T, req *http.Request) {
		t.Helper()
		for _, h := range []string{"Blade-Tenant-Id", "Traceparent", "Tracestate", "X-Trace-Id"} {
			require.Empty(t, req.Header.Values(h), "外部请求 %s 不得泄露内部头 %s", req.URL.Host, h)
		}
	}

	aliM, aliKey := fixtureMerchant(t, Alipay)
	wxM, wxKey := fixtureMerchant(t, WeChat)
	allinM, allinKey := fixtureMerchant(t, Allinpay)
	epayV2M, _, _ := fixtureEpayV2Merchant(t, false)
	epayV2M.GatewayURL = "https://v2.example.com/epay"

	var seenHosts []string
	f := newFactory(roundTripFunc(func(req *http.Request) (*http.Response, error) {
		assertNoInternalHeaders(t, req)
		seenHosts = append(seenHosts, req.URL.Host)
		switch req.URL.Host {
		case "openapi.alipay.com":
			require.NoError(t, req.ParseForm())
			method := req.Form.Get("method")
			key := strings.ReplaceAll(method, ".", "_") + "_response"
			payload := `{"code":"40004","sub_code":"ACQ.TRADE_NOT_EXIST"}`
			if method == "alipay.data.dataservice.bill.downloadurl.query" {
				payload = `{"code":"10000","bill_download_url":"https://dwbillcenter.alipay.com/billDownload?token=t"}`
			}
			sign := fixtureSignature(t, aliKey, crypto.SHA256, payload)
			return fixtureResponse(http.StatusOK, fmt.Sprintf(`{%q:%s,"sign":%q}`, key, payload, sign)), nil
		case "dwbillcenter.alipay.com":
			return fixtureResponse(http.StatusOK, "bill-content"), nil
		case "api.mch.weixin.qq.com":
			body := `{"code":"ORDER_NOT_EXIST"}`
			resp := fixtureResponse(http.StatusNotFound, body)
			resp.Header = weChatHeader(t, wxKey, wxM.Fields["platform_serial"], body, time.Now())
			return resp, nil
		case "vsp.allinpay.com":
			res := gopay.BodyMap{
				"cusid": allinM.MerchantRef, "appid": allinM.AppRef, "retcode": "SUCCESS",
				"signtype": "RSA", "trxstatus": "1001",
			}
			res.Set("sign", fixtureSignature(t, allinKey, crypto.SHA1, res.EncodeAliPaySignParams()))
			return fixtureResponse(http.StatusOK, res.JsonBody()), nil
		case "pay.example.com", "v2.example.com":
			return fixtureResponse(http.StatusOK, `{"code":-1,"msg":"订单不存在"}`), nil
		default:
			t.Fatalf("未预期外部主机 %q", req.URL.Host)
			return nil, nil
		}
	}))

	ali, err := f.New(aliM)
	require.NoError(t, err)
	_, err = ali.QueryPayment(ctx, "PAY_1")
	require.NoError(t, err)
	_, err = ali.TradeBill(ctx, time.Now())
	require.NoError(t, err)

	wx, err := f.New(wxM)
	require.NoError(t, err)
	_, err = wx.QueryPayment(ctx, "PAY_1")
	require.NoError(t, err)

	allin, err := f.New(allinM)
	require.NoError(t, err)
	_, err = allin.QueryPayment(ctx, "PAY_1")
	require.NoError(t, err)

	epay, err := f.New(Merchant{
		Provider: Epay, MerchantRef: "1234", AppRef: "app",
		GatewayURL: "https://pay.example.com/epay", Fields: map[string]string{"merchant_key": "secret"},
	})
	require.NoError(t, err)
	_, err = epay.QueryPayment(ctx, "PAY_1")
	require.NoError(t, err)

	epayV2, err := f.New(epayV2M)
	require.NoError(t, err)
	_, err = epayV2.QueryPayment(ctx, "PAY_1")
	require.NoError(t, err)

	require.Contains(t, seenHosts, "openapi.alipay.com")
	require.Contains(t, seenHosts, "dwbillcenter.alipay.com")
	require.Contains(t, seenHosts, "api.mch.weixin.qq.com")
	require.Contains(t, seenHosts, "vsp.allinpay.com")
	require.Contains(t, seenHosts, "pay.example.com")
	require.Contains(t, seenHosts, "v2.example.com")
}

// TestAlipayBeijingTimestamp 验证进程运行在 UTC 时区时，支付宝下单跳转 URL 与查单请求仍使用北京时间。
func TestAlipayBeijingTimestamp(t *testing.T) {
	origLocal := time.Local
	time.Local = time.UTC
	t.Cleanup(func() { time.Local = origLocal })

	m, k := fixtureMerchant(t, Alipay)
	var queryTimestamp string
	f := newFactory(roundTripFunc(func(req *http.Request) (*http.Response, error) {
		require.NoError(t, req.ParseForm())
		queryTimestamp = req.Form.Get("timestamp")
		payload := `{"code":"40004","sub_code":"ACQ.TRADE_NOT_EXIST"}`
		sign := fixtureSignature(t, k, crypto.SHA256, payload)
		return fixtureResponse(http.StatusOK, fmt.Sprintf(`{"alipay_trade_query_response":%s,"sign":%q}`, payload, sign)), nil
	}))
	adapter, err := f.New(m)
	require.NoError(t, err)

	assertBeijing := func(raw string) {
		t.Helper()
		require.NotEmpty(t, raw)
		parsedBJ, err := time.ParseInLocation(providerDateTime, raw, chinaTime)
		require.NoError(t, err)
		require.Less(t, math.Abs(time.Since(parsedBJ).Seconds()), 15.0, "timestamp=%s 应为东八区北京时间", raw)

		parsedUTC, err := time.ParseInLocation(providerDateTime, raw, time.UTC)
		require.NoError(t, err)
		require.Greater(t, math.Abs(time.Since(parsedUTC).Hours()), 7.0, "timestamp=%s 不应为 UTC 时间", raw)
	}

	for _, terminal := range []string{Desktop, Mobile} {
		checkout, err := adapter.Checkout(t.Context(), fixtureCheckout(Alipay, terminal))
		require.NoError(t, err)
		u, err := url.Parse(checkout.Value)
		require.NoError(t, err)
		assertBeijing(u.Query().Get("timestamp"))
	}

	_, err = adapter.QueryPayment(t.Context(), "PAY_fixture")
	require.NoError(t, err)
	assertBeijing(queryTimestamp)
}

// TestAlipayEdgeCases 验证支付宝无交易日账单、确定终态退款拒绝与表单参数走私防护。
func TestAlipayEdgeCases(t *testing.T) {
	m, k := fixtureMerchant(t, Alipay)
	var subCode string
	f := newFactory(roundTripFunc(func(req *http.Request) (*http.Response, error) {
		require.NoError(t, req.ParseForm())
		key := strings.ReplaceAll(req.Form.Get("method"), ".", "_") + "_response"
		payload := fmt.Sprintf(`{"code":"40004","msg":"Business Failed","sub_code":%q}`, subCode)
		sign := fixtureSignature(t, k, crypto.SHA256, payload)
		return fixtureResponse(http.StatusOK, fmt.Sprintf(`{%q:%s,"sign":%q}`, key, payload, sign)), nil
	}))
	adapter, err := f.New(m)
	require.NoError(t, err)

	// 无交易日账单返回空切片无报错。
	for _, code := range []string{"ISP.BILL_NOT_EXIST", "ACQ.BILL_NOT_EXIST", "isp.bill_not_exist"} {
		subCode = code
		raw, err := adapter.TradeBill(t.Context(), time.Now())
		require.NoError(t, err, code)
		require.Nil(t, raw)
	}
	subCode = "ACQ.INVALID_PARAMETER"
	_, err = adapter.TradeBill(t.Context(), time.Now())
	require.ErrorIs(t, err, ErrUnknown)

	// 确定终态退款拒绝码返回 RefundFailed，可恢复错误保持 ErrUnknown。
	for _, code := range []string{"ACQ.TRADE_NOT_EXIST", "ACQ.TRADE_HAS_CLOSE", "ACQ.REASON_TRADE_REFUND_FEE_ERR"} {
		subCode = code
		res, err := adapter.Refund(t.Context(), fixtureRefund())
		require.NoError(t, err, code)
		require.Equal(t, RefundFailed, res.State)
		require.Equal(t, "PAY_fixture", res.OrderNo)
		require.Equal(t, "REF_fixture", res.RefundNo)
	}
	subCode = "ACQ.SELLER_BALANCE_NOT_ENOUGH"
	res, err := adapter.Refund(t.Context(), fixtureRefund())
	require.ErrorIs(t, err, ErrUnknown)
	require.Equal(t, RefundUnknown, res.State)

	// 表单通知拦截含 & 或 = 的参数走私。
	smuggled := url.Values{
		"app_id":       {m.AppRef},
		"seller_id":    {m.MerchantRef},
		"out_trade_no": {"PAY_fixture"},
		"trade_no":     {"trade-fixture"},
		"trade_status": {"TRADE_SUCCESS"},
		"total_amount": {"12.34"},
		"gmt_payment":  {"2026-12-01 09:25:00"},
		"subject":      {"x&total_amount=0.01"},
		"sign_type":    {"RSA2"},
		"sign":         {"dummy"},
	}
	_, err = adapter.VerifyPaymentNotice(t.Context(), Notice{
		Header: http.Header{"Content-Type": {"application/x-www-form-urlencoded"}},
		Body:   []byte(smuggled.Encode()),
	})
	require.ErrorIs(t, err, ErrSignature)

	_, err = adapter.VerifyPaymentNotice(t.Context(), Notice{
		Header: http.Header{"Content-Type": {"application/x-www-form-urlencoded"}},
		Body:   []byte("a%3Db=1&sign_type=RSA2&sign=dummy"),
	})
	require.ErrorIs(t, err, ErrSignature)
}

// TestWeChatEdgeCases 验证微信未支付空 trade_type、无签名 5xx、重放窗口、错序列号、无交易日、超大账单及退款拒绝分类。
func TestWeChatEdgeCases(t *testing.T) {
	m, k := fixtureMerchant(t, WeChat)
	var status int
	var body string
	var unsigned bool
	var billRaw []byte

	f := newFactory(roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/v3/billdownload/file" {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader(string(billRaw))),
			}, nil
		}
		resp := fixtureResponse(status, body)
		if !unsigned {
			resp.Header = weChatHeader(t, k, m.Fields["platform_serial"], body, time.Now())
		}
		return resp, nil
	}))
	adapter, err := f.New(m)
	require.NoError(t, err)

	// NOTPAY / USERPAYING / PAYERROR / CLOSED / REVOKED 缺少 trade_type 时放行。
	allowedEmptyType := map[string]PaymentState{
		"NOTPAY":     PaymentPending,
		"USERPAYING": PaymentPending,
		"PAYERROR":   PaymentPending,
		"CLOSED":     PaymentClosed,
		"REVOKED":    PaymentClosed,
	}
	for wxState, want := range allowedEmptyType {
		status, unsigned = http.StatusOK, false
		body = fmt.Sprintf(`{"appid":"fixture-app","mchid":"fixture-seller","out_trade_no":"PAY_fixture","trade_state":%q}`, wxState)
		got, err := adapter.QueryPayment(t.Context(), "PAY_fixture")
		require.NoError(t, err, wxState)
		require.Equal(t, want, got.State, wxState)
	}

	// 非空 trade_type 非 NATIVE 或已付款/已退款缺少 trade_type 必须拒绝。
	for _, tc := range []struct {
		name, state, kind string
	}{
		{name: "NOTPAY非NATIVE", state: "NOTPAY", kind: "JSAPI"},
		{name: "CLOSED非NATIVE", state: "CLOSED", kind: "MWEB"},
		{name: "SUCCESS缺trade_type", state: "SUCCESS", kind: ""},
		{name: "REFUND缺trade_type", state: "REFUND", kind: ""},
	} {
		status, unsigned = http.StatusOK, false
		body = fmt.Sprintf(`{"appid":"fixture-app","mchid":"fixture-seller","out_trade_no":"PAY_fixture","trade_state":%q,"trade_type":%q,"transaction_id":"t-1","amount":{"total":1234,"currency":"CNY"},"success_time":"2026-12-01T09:25:00+08:00"}`, tc.state, tc.kind)
		_, err := adapter.QueryPayment(t.Context(), "PAY_fixture")
		require.ErrorIs(t, err, ErrMismatch, tc.name)
	}

	// 无签名 WAF 502 / 503 必须返回 ErrUnknown 而非 ErrSignature。
	for _, code := range []int{http.StatusBadGateway, http.StatusServiceUnavailable} {
		status, body, unsigned = code, "<html>502 Bad Gateway</html>", true
		_, err := adapter.QueryPayment(t.Context(), "PAY_fixture")
		require.ErrorIs(t, err, ErrUnknown, "status=%d", code)
	}

	// 通知 ±5 分钟重放窗口与错误平台公钥序列号必须被拒绝。
	const pay = `{"appid":"fixture-app","mchid":"fixture-seller","out_trade_no":"PAY_fixture","trade_state":"SUCCESS","trade_type":"NATIVE","transaction_id":"trade-fixture","amount":{"total":1234,"currency":"CNY"},"success_time":"2026-12-01T09:25:00+08:00"}`
	rawNotice := encryptedWeChatNotice(t, m.Fields["api_v3_key"], pay)
	for _, offset := range []time.Duration{-6 * time.Minute, 6 * time.Minute} {
		_, err := adapter.VerifyPaymentNotice(t.Context(), Notice{
			Header: weChatHeader(t, k, m.Fields["platform_serial"], rawNotice, time.Now().Add(offset)),
			Body:   []byte(rawNotice),
		})
		require.ErrorIs(t, err, ErrSignature, "offset=%s", offset)
	}
	_, err = adapter.VerifyPaymentNotice(t.Context(), Notice{
		Header: weChatHeader(t, k, "PUB_KEY_ID_wrong", rawNotice, time.Now()),
		Body:   []byte(rawNotice),
	})
	require.ErrorIs(t, err, ErrSignature)

	// 无交易日返回 NO_STATEMENT_EXIST / NO_BILL_EXIST 时返回 (nil, nil)。
	for _, errCode := range []string{"NO_STATEMENT_EXIST", "NO_BILL_EXIST"} {
		status, unsigned = http.StatusBadRequest, false
		body = fmt.Sprintf(`{"code":%q,"message":"账单不存在"}`, errCode)
		raw, err := adapter.TradeBill(t.Context(), time.Now())
		require.NoError(t, err, errCode)
		require.Nil(t, raw)
	}

	// 超大微信账单超过 maxBillBody 时返回 ErrUnknown 而非误导性 ErrSignature。
	billRaw = make([]byte, maxBillBody+1)
	sum := sha1.Sum(billRaw)
	status, unsigned = http.StatusOK, false
	body = fmt.Sprintf(`{"download_url":"https://api.mch.weixin.qq.com/v3/billdownload/file?token=big","hash_type":"SHA1","hash_value":%q}`, hex.EncodeToString(sum[:]))
	_, err = adapter.TradeBill(t.Context(), time.Now())
	require.ErrorIs(t, err, ErrUnknown)

	// 确定终态退款拒绝码返回 RefundFailed，余额不足等可恢复错误保持 ErrUnknown。
	for _, errCode := range []string{"ORDER_NOT_EXIST", "TRADE_OVERDUE", "PARAM_ERROR"} {
		status, unsigned = http.StatusBadRequest, false
		body = fmt.Sprintf(`{"code":%q,"message":"declined"}`, errCode)
		res, err := adapter.Refund(t.Context(), fixtureRefund())
		require.NoError(t, err, errCode)
		require.Equal(t, RefundFailed, res.State)
	}
	status, unsigned = http.StatusForbidden, false
	body = `{"code":"NOT_ENOUGH","message":"余额不足"}`
	res, err := adapter.Refund(t.Context(), fixtureRefund())
	require.ErrorIs(t, err, ErrUnknown)
	require.Equal(t, RefundUnknown, res.State)
}

// TestAllinpayEdgeCases 验证通联 trxamt 回退、空 trxstatus 拒绝、trxcode 方式映射与参数走私防护。
func TestAllinpayEdgeCases(t *testing.T) {
	m, k := fixtureMerchant(t, Allinpay)
	var trxStatus, trxCode string
	f := newFactory(roundTripFunc(func(req *http.Request) (*http.Response, error) {
		require.NoError(t, req.ParseForm())
		res := gopay.BodyMap{
			"cusid": m.MerchantRef, "appid": m.AppRef, "retcode": "SUCCESS",
			"signtype": "RSA", "trxstatus": trxStatus, "reqsn": req.Form.Get("reqsn"),
			"trxid": "trade-1", "trxamt": "1234", "fintime": "20261201092500",
		}
		if trxCode != "" {
			res.Set("trxcode", trxCode)
		}
		res.Set("sign", fixtureSignature(t, k, crypto.SHA1, res.EncodeAliPaySignParams()))
		return fixtureResponse(http.StatusOK, res.JsonBody()), nil
	}))
	adapter, err := f.New(m)
	require.NoError(t, err)

	// 空 trxstatus 在查单、退款、退款查询、通知中均映射为 Unknown 并返回 ErrUnknown。
	trxStatus, trxCode = "", ""
	p, err := adapter.QueryPayment(t.Context(), "PAY_fixture")
	require.ErrorIs(t, err, ErrUnknown)
	require.Equal(t, PaymentUnknown, p.State)

	rf, err := adapter.Refund(t.Context(), fixtureRefund())
	require.ErrorIs(t, err, ErrUnknown)
	require.Equal(t, RefundUnknown, rf.State)

	rf, err = adapter.QueryRefund(t.Context(), fixtureRefund())
	require.ErrorIs(t, err, ErrUnknown)
	require.Equal(t, RefundUnknown, rf.State)

	// 查单 trxcode 映射 Alipay / WeChat。
	trxStatus, trxCode = "0000", "VSP511"
	p, err = adapter.QueryPayment(t.Context(), "PAY_fixture")
	require.NoError(t, err)
	require.Equal(t, Alipay, p.Method)

	trxStatus, trxCode = "0000", "VSP501"
	p, err = adapter.QueryPayment(t.Context(), "PAY_fixture")
	require.NoError(t, err)
	require.Equal(t, WeChat, p.Method)

	// 通知中 initamt 为空时回退读取 trxamt，且合理映射 trxcode。
	fields := gopay.BodyMap{
		"cusid": m.MerchantRef, "appid": m.AppRef, "cusorderid": "PAY_fixture",
		"trxamt": "1234", "trxid": "trade-fixture", "paytime": "20261201092500",
		"trxstatus": "0000", "trxcode": "VSP501", "signtype": "RSA",
	}
	fields.Set("sign", fixtureSignature(t, k, crypto.SHA1, fields.EncodeAliPaySignParams()))
	p, err = adapter.VerifyPaymentNotice(t.Context(), fixtureForm(fields))
	require.NoError(t, err)
	require.Equal(t, PaymentPaid, p.State)
	require.EqualValues(t, 1234, p.AmountFen)
	require.Equal(t, WeChat, p.Method)

	// 通知中空 trxstatus 返回 ErrUnknown。
	emptyStatus := gopay.BodyMap{
		"cusid": m.MerchantRef, "appid": m.AppRef, "cusorderid": "PAY_fixture",
		"trxamt": "1234", "trxid": "trade-fixture", "paytime": "20261201092500",
		"trxstatus": "", "signtype": "RSA",
	}
	emptyStatus.Set("sign", fixtureSignature(t, k, crypto.SHA1, emptyStatus.EncodeAliPaySignParams()))
	p, err = adapter.VerifyPaymentNotice(t.Context(), fixtureForm(emptyStatus))
	require.ErrorIs(t, err, ErrUnknown)
	require.Equal(t, PaymentUnknown, p.State)

	// 表单参数走私被拒绝。
	_, err = adapter.VerifyPaymentNotice(t.Context(), Notice{
		Header: http.Header{"Content-Type": {"application/x-www-form-urlencoded"}},
		Body:   []byte("cusid=fixture-seller&appid=fixture-app&trxreserved=a%26trxamt%3D1&sign=dummy"),
	})
	require.ErrorIs(t, err, ErrSignature)
}

// TestValidateCredentialsNegative 验证各渠道非法凭据、弱密钥、多余字段与非法标识均被拒绝。
func TestValidateCredentialsNegative(t *testing.T) {
	weakKey, err := rsa.GenerateKey(rand.Reader, 1024)
	require.NoError(t, err)
	weakPriv := string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(weakKey)}))
	weakPubDER, err := x509.MarshalPKIXPublicKey(&weakKey.PublicKey)
	require.NoError(t, err)
	weakPub := string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: weakPubDER}))

	validAli, _ := fixtureMerchant(t, Alipay)
	validWx, _ := fixtureMerchant(t, WeChat)
	validAllin, _ := fixtureMerchant(t, Allinpay)

	cases := []struct {
		name        string
		provider    string
		merchantRef string
		appRef      string
		fields      map[string]string
		wantErr     error
	}{
		{name: "未知渠道", provider: "UNKNOWN", merchantRef: "m1", appRef: "a1", fields: validAli.Fields, wantErr: ErrUnsupported},
		{name: "非法商户标识", provider: Epay, merchantRef: "bad id", appRef: "a1", fields: map[string]string{"merchant_key": "k"}, wantErr: ErrCredentials},
		{name: "非法应用标识", provider: Epay, merchantRef: "m1", appRef: "", fields: map[string]string{"merchant_key": "k"}, wantErr: ErrCredentials},
		{name: "易支付空密钥", provider: Epay, merchantRef: "m1", appRef: "a1", fields: map[string]string{"merchant_key": ""}, wantErr: ErrCredentials},
		{name: "易支付首尾空格密钥", provider: Epay, merchantRef: "m1", appRef: "a1", fields: map[string]string{"merchant_key": " k "}, wantErr: ErrCredentials},
		{name: "易支付含换行密钥", provider: Epay, merchantRef: "m1", appRef: "a1", fields: map[string]string{"merchant_key": "k\nv"}, wantErr: ErrCredentials},
		{name: "易支付超长密钥", provider: Epay, merchantRef: "m1", appRef: "a1", fields: map[string]string{"merchant_key": strings.Repeat("k", 257)}, wantErr: ErrCredentials},
		{name: "易支付多余字段", provider: Epay, merchantRef: "m1", appRef: "a1", fields: map[string]string{"merchant_key": "k", "extra": "1"}, wantErr: ErrCredentials},
		{name: "支付宝非法wap_enabled", provider: Alipay, merchantRef: "m1", appRef: "a1", fields: map[string]string{
			"private_key": validAli.Fields["private_key"], "public_key": validAli.Fields["public_key"], "wap_enabled": "yes",
		}, wantErr: ErrCredentials},
		{name: "支付宝多余字段", provider: Alipay, merchantRef: "m1", appRef: "a1", fields: map[string]string{
			"private_key": validAli.Fields["private_key"], "public_key": validAli.Fields["public_key"], "unknown": "1",
		}, wantErr: ErrCredentials},
		{name: "支付宝1024位弱私钥", provider: Alipay, merchantRef: "m1", appRef: "a1", fields: map[string]string{
			"private_key": weakPriv, "public_key": validAli.Fields["public_key"],
		}, wantErr: ErrCredentials},
		{name: "支付宝1024位弱公钥", provider: Alipay, merchantRef: "m1", appRef: "a1", fields: map[string]string{
			"private_key": validAli.Fields["private_key"], "public_key": weakPub,
		}, wantErr: ErrCredentials},
		{name: "支付宝PEM尾随垃圾", provider: Alipay, merchantRef: "m1", appRef: "a1", fields: map[string]string{
			"private_key": validAli.Fields["private_key"] + "garbage", "public_key": validAli.Fields["public_key"],
		}, wantErr: ErrCredentials},
		{name: "微信api_v3_key长度不足", provider: WeChat, merchantRef: "m1", appRef: "a1", fields: map[string]string{
			"private_key": validWx.Fields["private_key"], "public_key": validWx.Fields["public_key"],
			"merchant_serial": "s1", "platform_serial": "s2", "api_v3_key": "short",
		}, wantErr: ErrCredentials},
		{name: "微信非法序列号", provider: WeChat, merchantRef: "m1", appRef: "a1", fields: map[string]string{
			"private_key": validWx.Fields["private_key"], "public_key": validWx.Fields["public_key"],
			"merchant_serial": "bad serial", "platform_serial": "s2", "api_v3_key": validWx.Fields["api_v3_key"],
		}, wantErr: ErrCredentials},
		{name: "通联非法org_id", provider: Allinpay, merchantRef: "m1", appRef: "a1", fields: map[string]string{
			"private_key": validAllin.Fields["private_key"], "public_key": validAllin.Fields["public_key"], "org_id": "bad/org",
		}, wantErr: ErrCredentials},
		{name: "易支付V2缺少私钥", provider: EpayV2, merchantRef: "1001", appRef: "a1", fields: map[string]string{
			"public_key": validAli.Fields["public_key"],
		}, wantErr: ErrCredentials},
		{name: "易支付V2缺少公钥", provider: EpayV2, merchantRef: "1001", appRef: "a1", fields: map[string]string{
			"private_key": validAli.Fields["private_key"],
		}, wantErr: ErrCredentials},
		{name: "易支付V2多余字段merchant_key", provider: EpayV2, merchantRef: "1001", appRef: "a1", fields: map[string]string{
			"private_key": validAli.Fields["private_key"], "public_key": validAli.Fields["public_key"], "merchant_key": "k",
		}, wantErr: ErrCredentials},
		{name: "易支付V21024位弱私钥", provider: EpayV2, merchantRef: "1001", appRef: "a1", fields: map[string]string{
			"private_key": weakPriv, "public_key": validAli.Fields["public_key"],
		}, wantErr: ErrCredentials},
		{name: "易支付V21024位弱公钥", provider: EpayV2, merchantRef: "1001", appRef: "a1", fields: map[string]string{
			"private_key": validAli.Fields["private_key"], "public_key": weakPub,
		}, wantErr: ErrCredentials},
		{name: "易支付V2前导垃圾PEM", provider: EpayV2, merchantRef: "1001", appRef: "a1", fields: map[string]string{
			"private_key": "garbage" + validAli.Fields["private_key"], "public_key": validAli.Fields["public_key"],
		}, wantErr: ErrCredentials},
		{name: "易支付V2尾随垃圾PEM", provider: EpayV2, merchantRef: "1001", appRef: "a1", fields: map[string]string{
			"private_key": validAli.Fields["private_key"], "public_key": validAli.Fields["public_key"] + "garbage",
		}, wantErr: ErrCredentials},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateCredentials(tc.provider, tc.merchantRef, tc.appRef, tc.fields)
			require.ErrorIs(t, err, tc.wantErr)
		})
	}
}
