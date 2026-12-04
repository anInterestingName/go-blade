// Package channel 验证易支付付款协议和动态网关出站边界。
package channel

import (
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestEpayV1 验证金额序列化、服务端下单、原单查询与通知验签。
func TestEpayV1(t *testing.T) {
	const key = "payment-fixture-key"
	factory := newFactory(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		require.Equal(t, "pay.example.com", r.URL.Host)
		var body string
		switch r.URL.Path {
		case "/epay/mapi.php":
			require.Equal(t, http.MethodPost, r.Method)
			require.NoError(t, r.ParseForm())
			require.Equal(t, "1234", r.PostForm.Get("pid"))
			require.Equal(t, "100", r.PostForm.Get("out_trade_no"))
			require.Equal(t, "1.28", r.PostForm.Get("money"))
			require.Equal(t, "wxpay", r.PostForm.Get("type"))
			require.Equal(t, "203.0.113.20", r.PostForm.Get("clientip"))
			require.Equal(t, epaySign(r.PostForm, key), r.PostForm.Get("sign"))
			require.Empty(t, r.PostForm.Get("key"))
			body = "{\"code\":1,\"qrcode\":\"weixin://wxpay/fixture\"}"
		case "/epay/api.php":
			require.Equal(t, http.MethodGet, r.Method)
			require.True(t, r.Body == nil || r.Body == http.NoBody)
			require.Equal(t, "order", r.URL.Query().Get("act"))
			require.Equal(t, "1234", r.URL.Query().Get("pid"))
			require.Equal(t, key, r.URL.Query().Get("key"))
			require.Equal(t, "100", r.URL.Query().Get("out_trade_no"))
			body = "{\"code\":\"1\",\"status\":1,\"pid\":1234,\"out_trade_no\":\"100\",\"trade_no\":\"upstream-1\",\"type\":\"wxpay\",\"money\":1.28,\"endtime\":\"2026-12-01 11:00:00\"}"
		default:
			t.Fatalf("非预期渠道路径 %q", r.URL.Path)
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
	}))
	adapter, err := factory.New(Merchant{Provider: Epay, MerchantRef: "1234", AppRef: "app",
		GatewayURL: "https://pay.example.com/epay/", Fields: map[string]string{"merchant_key": key}})
	require.NoError(t, err)
	checkout, err := adapter.Checkout(t.Context(), CheckoutRequest{
		OrderNo: "100", Method: WeChat, Terminal: Desktop, Subject: "积分充值", AmountFen: 128,
		NotifyURL: "https://gw.example.com/notify", ReturnURL: "https://shop.example.com/paid",
		ExpiresAt: time.Now().Add(time.Minute), ClientIP: "203.0.113.20",
	})
	require.NoError(t, err)
	require.Equal(t, Checkout{State: PaymentPending, Kind: "QR", Value: "weixin://wxpay/fixture"}, checkout)
	fact, err := adapter.QueryPayment(t.Context(), "100")
	require.NoError(t, err)
	require.Equal(t, WeChat, fact.Method)
	require.EqualValues(t, 128, fact.AmountFen)
	require.Equal(t, "1234", fact.MerchantRef)
	require.Equal(t, "upstream-1", fact.TradeNo)

	fields := url.Values{"pid": {"1234"}, "out_trade_no": {"100"}, "trade_no": {"upstream-1"},
		"type": {"wxpay"}, "money": {"1.28"}, "trade_status": {"TRADE_SUCCESS"}, "sign_type": {"MD5"}}
	fields.Set("sign", epaySign(fields, key))
	notice := func(raw string) (Payment, error) {
		return adapter.VerifyPaymentNotice(t.Context(), Notice{
			Header: http.Header{"Content-Type": {"application/x-www-form-urlencoded"}}, Body: []byte(raw),
		})
	}
	notified, err := notice(fields.Encode())
	require.NoError(t, err)
	require.Equal(t, fact.OrderNo, notified.OrderNo)
	require.Equal(t, fact.AmountFen, notified.AmountFen)
	require.Equal(t, "success", string(adapter.AcknowledgePayment(true).Body))
	_, err = notice(fields.Encode() + "&money=1.00")
	require.ErrorIs(t, err, ErrSignature)
	fields.Set("money", "2.28")
	_, err = notice(fields.Encode())
	require.ErrorIs(t, err, ErrSignature)
	fields.Set("pid", "9999")
	fields.Set("sign", epaySign(fields, key))
	_, err = notice(fields.Encode())
	require.ErrorIs(t, err, ErrMismatch)
}

// TestEpayPublicGateway 验证配置和出站地址拒绝内部目标。
func TestEpayPublicGateway(t *testing.T) {
	for _, gateway := range []string{"http://pay.example.com", "https://pay.example.com:443", "https://127.0.0.1", "https://169.254.169.254",
		"https://login:secret@pay.example.com", "https://pay.example.com?key=secret", "https://pay.example.com/#fragment"} {
		_, err := NormalizeEpayGateway(gateway)
		require.ErrorIs(t, err, ErrCredentials, gateway)
	}
	actual, err := NormalizeEpayGateway("https://PAY.Example.com/api/")
	require.NoError(t, err)
	require.Equal(t, "https://pay.example.com/api", actual)
	for _, ip := range []string{"127.0.0.1", "169.254.169.254", "10.0.0.1", "100.64.0.1", "192.168.0.1", "198.18.0.1",
		"::1", "::ffff:127.0.0.1", "fd00::1", "64:ff9b::7f00:1", "2002:7f00:1::1"} {
		require.False(t, publicPaymentIP(netip.MustParseAddr(ip)), ip)
	}
	require.True(t, publicPaymentIP(netip.MustParseAddr("1.1.1.1")))
}

// TestEpayTransportSSRF 验证拨号层拦截非 443 端口与私网地址，且客户端禁止自动重定向。
func TestEpayTransportSSRF(t *testing.T) {
	tr := epayTransport()
	require.Nil(t, tr.Proxy)

	blockedTargets := []string{
		"pay.example.com:80",
		"pay.example.com:8443",
		"1.1.1.1:8080",
		"missing-port",
		"127.0.0.1:443",
		"10.0.0.1:443",
		"169.254.169.254:443",
		"[::1]:443",
	}
	for _, addr := range blockedTargets {
		conn, err := tr.DialContext(t.Context(), "tcp", addr)
		require.Nil(t, conn, addr)
		require.ErrorIs(t, err, ErrRequest, addr)
	}

	// 验证重定向不被自动跟随且按未知结果拒绝。
	var hits atomic.Int32
	factory := newFactory(roundTripFunc(func(req *http.Request) (*http.Response, error) {
		hits.Add(1)
		resp := &http.Response{
			StatusCode: http.StatusFound,
			Header:     http.Header{"Location": {"https://evil.example.com/steal"}},
			Body:       io.NopCloser(strings.NewReader("")),
		}
		return resp, nil
	}))
	adapter, err := factory.New(Merchant{
		Provider: Epay, MerchantRef: "1234", AppRef: "app",
		GatewayURL: "https://pay.example.com/epay", Fields: map[string]string{"merchant_key": "secret"},
	})
	require.NoError(t, err)
	_, err = adapter.QueryPayment(t.Context(), "100")
	require.ErrorIs(t, err, ErrUnknown)
	require.EqualValues(t, 1, hits.Load(), "不得跟随 302 重定向发起第二次请求")
}

// TestEpayEdgeCases 验证 QRCode 控制字符拒绝与查单订单不存在语义。
func TestEpayEdgeCases(t *testing.T) {
	const key = "payment-fixture-key"
	var respBody string
	factory := newFactory(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(respBody))}, nil
	}))
	adapter, err := factory.New(Merchant{
		Provider: Epay, MerchantRef: "1234", AppRef: "app",
		GatewayURL: "https://pay.example.com", Fields: map[string]string{"merchant_key": key},
	})
	require.NoError(t, err)

	req := CheckoutRequest{
		OrderNo: "100", Method: WeChat, Terminal: Desktop, Subject: "积分充值", AmountFen: 128,
		NotifyURL: "https://gw.example.com/notify", ExpiresAt: time.Now().Add(time.Minute),
	}
	for _, badQR := range []string{"weixin://qr\rinject", "weixin://qr\ninject", "weixin://qr\x00null"} {
		respBody = fmt.Sprintf(`{"code":1,"qrcode":%q}`, badQR)
		_, err := adapter.Checkout(t.Context(), req)
		require.ErrorIs(t, err, ErrUnknown, badQR)
	}
	// 非法 QRCode 但带合法 HTTPS payurl 时降级为 REDIRECT。
	respBody = `{"code":1,"qrcode":"bad\nqr","payurl":"https://pay.example.com/cashier"}`
	out, err := adapter.Checkout(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, "REDIRECT", out.Kind)
	require.Equal(t, "https://pay.example.com/cashier", out.Value)

	// 查单明确返回订单不存在映射为 PaymentNotFound，凭据错误映射为 ErrCredentials，其他错误保持 ErrUnknown。
	for _, tc := range []struct {
		code string
		msg  string
	}{
		{code: "-1", msg: "订单不存在"},
		{code: "0", msg: "订单不存在！"},
		{code: "0", msg: "订单编号不存在！"},
		{code: "-1", msg: "订单号不存在"},
		{code: "0", msg: "该订单不存在"},
		{code: "0", msg: "查无此订单"},
		{code: "-1", msg: "Order Not Found"},
		{code: "0", msg: "order does not exist!"},
	} {
		respBody = fmt.Sprintf(`{"code":%s,"msg":%q}`, tc.code, tc.msg)
		got, err := adapter.QueryPayment(t.Context(), "100")
		require.NoError(t, err, tc.msg)
		require.Equal(t, PaymentNotFound, got.State, tc.msg)
		require.Equal(t, "100", got.OrderNo, tc.msg)
	}
	for _, tc := range []struct {
		code string
		msg  string
	}{
		{code: "-1", msg: "KEY校验失败"},
		{code: "0", msg: "商户pid不存在或key错误，请检查"},
		{code: "-1", msg: "商户不存在"},
	} {
		respBody = fmt.Sprintf(`{"code":%s,"msg":%q}`, tc.code, tc.msg)
		_, err = adapter.QueryPayment(t.Context(), "100")
		require.ErrorIs(t, err, ErrCredentials, tc.msg)
	}
	for _, tc := range []struct {
		code string
		msg  string
	}{
		{code: "0", msg: "pid及key为必选参数，不可留空"},
		{code: "-1", msg: "系统繁忙"},
	} {
		respBody = fmt.Sprintf(`{"code":%s,"msg":%q}`, tc.code, tc.msg)
		_, err = adapter.QueryPayment(t.Context(), "100")
		require.ErrorIs(t, err, ErrUnknown, tc.msg)
	}
}

// TestEpayCircuitBreakerIsolation 验证易支付按规范化网关主机隔离熔断器并限制容量上限。
func TestEpayCircuitBreakerIsolation(t *testing.T) {
	var badHits, goodHits atomic.Int32
	factory := newFactory(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		switch r.URL.Host {
		case "bad.example.com":
			badHits.Add(1)
			return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: io.NopCloser(strings.NewReader("down"))}, nil
		case "good.example.com":
			goodHits.Add(1)
			body := `{"code":"1","status":1,"pid":1234,"out_trade_no":"100","trade_no":"t-1","type":"wxpay","money":1.28,"endtime":"2026-12-01 11:00:00"}`
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
		default:
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"code":-1,"msg":"订单不存在"}`))}, nil
		}
	}))

	badAdapter, err := factory.New(Merchant{
		Provider: Epay, MerchantRef: "1234", AppRef: "app1",
		GatewayURL: "https://BAD.Example.com/api/", Fields: map[string]string{"merchant_key": "k1"},
	})
	require.NoError(t, err)
	badSameHost, err := factory.New(Merchant{
		Provider: Epay, MerchantRef: "1234", AppRef: "app1b",
		GatewayURL: "https://bad.example.com/v2", Fields: map[string]string{"merchant_key": "k1"},
	})
	require.NoError(t, err)
	goodAdapter, err := factory.New(Merchant{
		Provider: Epay, MerchantRef: "1234", AppRef: "app2",
		GatewayURL: "https://good.example.com/api", Fields: map[string]string{"merchant_key": "k2"},
	})
	require.NoError(t, err)

	// 连续 5 次 503 触发 bad.example.com 熔断打开。
	for range 5 {
		_, err := badAdapter.QueryPayment(t.Context(), "100")
		require.ErrorIs(t, err, ErrUnknown)
	}
	require.EqualValues(t, 5, badHits.Load())

	// 第 6 次请求及同 Host 其他路径被熔断器短路，不再触达传输层。
	_, err = badAdapter.QueryPayment(t.Context(), "100")
	require.ErrorIs(t, err, ErrUnknown)
	_, err = badSameHost.QueryPayment(t.Context(), "100")
	require.ErrorIs(t, err, ErrUnknown)
	require.EqualValues(t, 5, badHits.Load())

	// 其他正常易支付网关主机不受影响。
	got, err := goodAdapter.QueryPayment(t.Context(), "100")
	require.NoError(t, err)
	require.Equal(t, PaymentPaid, got.State)
	require.EqualValues(t, 1, goodHits.Load())

	// 并发创建超过 maxEpayClients 个独立网关主机，容量受上限保护且溢出回退共享客户端。
	var wg sync.WaitGroup
	for i := range maxEpayClients + 12 {
		wg.Go(func() {
			adapter, err := factory.New(Merchant{
				Provider: Epay, MerchantRef: "1234", AppRef: "app",
				GatewayURL: fmt.Sprintf("https://host-%d.example.com", i),
				Fields:     map[string]string{"merchant_key": "k"},
			})
			require.NoError(t, err)
			res, err := adapter.QueryPayment(t.Context(), "100")
			require.NoError(t, err)
			require.Equal(t, PaymentNotFound, res.State)
		})
	}
	wg.Wait()
	factory.epayMu.Lock()
	clientCount := len(factory.epayClients)
	factory.epayMu.Unlock()
	require.Equal(t, maxEpayClients, clientCount)
	require.Same(t, factory.clients[Epay], factory.epayClient("overflow.example.com"))
}
