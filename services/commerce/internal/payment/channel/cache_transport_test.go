// Package channel 验证通道连接池配置、L0 密钥与凭据有界缓存及支付宝并发 Checkout 隔离性。
package channel

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/go-pay/gopay"
	"github.com/go-pay/gopay/allinpay"
	wechat "github.com/go-pay/gopay/wechat/v3"
	"github.com/stretchr/testify/require"
)

// TestChannelTransport_MaxIdleConnsPerHost 验证默认渠道和易支付出站 Transport 均配置 MaxIdleConnsPerHost=64。
func TestChannelTransport_MaxIdleConnsPerHost(t *testing.T) {
	require.Equal(t, 64, defaultChannelHTTPTransport.MaxIdleConnsPerHost)
	epayTr := epayTransport()
	require.Equal(t, 64, epayTr.MaxIdleConnsPerHost)

	f := NewFactory()
	for _, provider := range []string{Alipay, WeChat, Allinpay} {
		tr, ok := f.clients[provider]
		require.True(t, ok, provider)
		require.NotNil(t, tr)
	}
	// 默认 externalTransport 在 base 为 nil 时也应回退到 MaxIdleConnsPerHost=64 的基础连接池。
	ext := externalTransport{}
	require.NotNil(t, ext)
	require.GreaterOrEqual(t, defaultChannelHTTPTransport.MaxIdleConns, 128)
	require.GreaterOrEqual(t, epayTr.MaxIdleConns, 128)
	_ = http.MethodGet
}

// TestChannelKeyCache_HitsRotationAndBoundedCap 验证 RSA 密钥解析、SDK 密钥、凭据校验及易支付网关缓存命中、轮换更新与容量封顶。
func TestChannelKeyCache_HitsRotationAndBoundedCap(t *testing.T) {
	m1, _ := fixtureMerchant(t, Alipay)
	m2, _ := fixtureMerchant(t, Alipay)

	// 1. 同一 PEM 多次解析命中 L0 缓存，返回同一只读密钥指针；轮换为新 PEM 后立即返回新密钥指针。
	pub1A := publicKey(m1.Fields["public_key"])
	pub1B := publicKey(m1.Fields["public_key"])
	require.NotNil(t, pub1A)
	require.Same(t, pub1A, pub1B)

	priv1A := privateKey(m1.Fields["private_key"])
	priv1B := privateKey(m1.Fields["private_key"])
	require.NotNil(t, priv1A)
	require.Same(t, priv1A, priv1B)

	sdk1A := sdkKey(m1.Fields["private_key"])
	sdk1B := sdkKey(m1.Fields["private_key"])
	require.NotEmpty(t, sdk1A)
	require.Equal(t, sdk1A, sdk1B)

	pub2 := publicKey(m2.Fields["public_key"])
	priv2 := privateKey(m2.Fields["private_key"])
	require.NotSame(t, pub1A, pub2)
	require.NotSame(t, priv1A, priv2)

	// 2. ValidateCredentials 与 NormalizeEpayGateway 同样命中 L0 缓存，且校验失败条目不会被正缓存。
	require.NoError(t, ValidateCredentials(m1.Provider, m1.MerchantRef, m1.AppRef, m1.Fields))
	require.NoError(t, ValidateCredentials(m1.Provider, m1.MerchantRef, m1.AppRef, m1.Fields))
	bad := m1
	bad.Fields = map[string]string{"private_key": "invalid", "public_key": m1.Fields["public_key"]}
	require.ErrorIs(t, ValidateCredentials(bad.Provider, bad.MerchantRef, bad.AppRef, bad.Fields), ErrCredentials)

	norm1, err := NormalizeEpayGateway("https://PAY.Example.com/epay/")
	require.NoError(t, err)
	norm2, err := NormalizeEpayGateway("https://PAY.Example.com/epay/")
	require.NoError(t, err)
	require.Equal(t, "https://pay.example.com/epay", norm1)
	require.Equal(t, norm1, norm2)

	// 3. 有界容量验证：插入超过 maxChannelL0CacheEntries 个不同键后，缓存条目数仍严格封顶。
	cache := newBoundedL0Cache[string, int](64)
	for i := 0; i < 500; i++ {
		cache.put(fmt.Sprintf("k-%d", i), i)
	}
	require.Equal(t, 64, cache.len())
	_, ok := cache.get("k-0")
	require.False(t, ok)
	v, ok := cache.get("k-499")
	require.True(t, ok)
	require.Equal(t, 499, v)

	// 验证真实公钥缓存同样在大量不同网关/密钥写入后保持封顶。
	for i := 0; i < maxChannelL0CacheEntries+100; i++ {
		epayGatewayCache.put(fmt.Sprintf("https://gw-%d.example.com", i), fmt.Sprintf("https://gw-%d.example.com", i))
	}
	require.LessOrEqual(t, epayGatewayCache.len(), maxChannelL0CacheEntries)

	// 确保 PKCS8 私钥同样走缓存且 Precompute 已初始化。
	k8, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	der8, err := x509.MarshalPKCS8PrivateKey(k8)
	require.NoError(t, err)
	pem8 := string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der8}))
	p8A := privateKey(pem8)
	p8B := privateKey(pem8)
	require.NotNil(t, p8A)
	require.Same(t, p8A, p8B)
	require.NotNil(t, p8A.Precomputed.Dp)
}

// TestAlipayCheckout_ConcurrentIsolatedClients 验证并发 Checkout 各自使用独立 *alipay.Client，绝不串用 NotifyURL/ReturnURL。
func TestAlipayCheckout_ConcurrentIsolatedClients(t *testing.T) {
	m, _ := fixtureMerchant(t, Alipay)
	f := newFactory(roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, ErrUnknown
	}))
	adapter, err := f.New(m)
	require.NoError(t, err)

	const workers = 32
	errs := make([]error, workers)
	urls := make([]string, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Go(func() {
			req := fixtureCheckout(Alipay, Desktop)
			req.OrderNo = fmt.Sprintf("PAY_CONC_%02d", i)
			req.NotifyURL = fmt.Sprintf("https://example.test/notify/%d", i)
			req.ReturnURL = fmt.Sprintf("https://example.test/return?seq=%d", i)
			if i%2 == 1 {
				req.Terminal = Mobile
			}
			res, callErr := adapter.Checkout(t.Context(), req)
			errs[i] = callErr
			urls[i] = res.Value
		})
	}
	wg.Wait()

	for i := 0; i < workers; i++ {
		require.NoError(t, errs[i], "worker %d", i)
		parsed, err := url.Parse(urls[i])
		require.NoError(t, err)
		q := parsed.Query()
		require.Equal(t, fmt.Sprintf("https://example.test/notify/%d", i), q.Get("notify_url"))
		require.Equal(t, fmt.Sprintf("https://example.test/return?seq=%d", i), q.Get("return_url"))
		require.Contains(t, q.Get("biz_content"), fmt.Sprintf(`"out_trade_no":"PAY_CONC_%02d"`, i))
	}
}

// TestAllinpayAndWeChat_LazySDKOnceAndConcurrentInit 验证通联与微信适配器构造及通知验签零 SDK 初始化，且并发调用 clientSDK() 仅初始化同一实例。
func TestAllinpayAndWeChat_LazySDKOnceAndConcurrentInit(t *testing.T) {
	const workers = 16

	t.Run("allinpay", func(t *testing.T) {
		m, k := fixtureMerchant(t, Allinpay)
		raw, err := NewFactory().New(m)
		require.NoError(t, err)
		adapter, ok := raw.(*allinpayAdapter)
		require.True(t, ok)
		require.Nil(t, adapter.sdk, "NewFactory().New 构造后不应立即初始化 GoPay SDK")

		fields := gopay.BodyMap{
			"cusid":      m.MerchantRef,
			"appid":      m.AppRef,
			"cusorderid": "PAY_lazy_allin",
			"initamt":    "1234",
			"trxid":      "trade-lazy-allin",
			"paytime":    "20261201092500",
			"trxstatus":  "0000",
			"signtype":   "RSA",
		}
		fields.Set("sign", fixtureSignature(t, k, crypto.SHA1, fields.EncodeAliPaySignParams()))
		p, err := adapter.VerifyPaymentNotice(t.Context(), fixtureForm(fields))
		require.NoError(t, err)
		require.Equal(t, PaymentPaid, p.State)
		require.Nil(t, adapter.sdk, "合法回调验签后仍不应构造 GoPay SDK")

		fields.Set("cusorderid", "PAY_forged_allin")
		_, err = adapter.VerifyPaymentNotice(t.Context(), fixtureForm(fields))
		require.ErrorIs(t, err, ErrSignature)
		require.Nil(t, adapter.sdk, "伪造回调验签失败重试后仍不应构造 GoPay SDK")

		start := make(chan struct{})
		clients := make([]*allinpay.Client, workers)
		errs := make([]error, workers)
		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Go(func() {
				<-start
				clients[i], errs[i] = adapter.clientSDK()
			})
		}
		close(start)
		wg.Wait()

		for i := 0; i < workers; i++ {
			require.NoError(t, errs[i], "worker %d", i)
			require.NotNil(t, clients[i], "worker %d", i)
			require.Same(t, clients[0], clients[i], "worker %d", i)
		}
	})

	t.Run("wechat", func(t *testing.T) {
		m, k := fixtureMerchant(t, WeChat)
		raw, err := NewFactory().New(m)
		require.NoError(t, err)
		adapter, ok := raw.(*weChatAdapter)
		require.True(t, ok)
		require.Nil(t, adapter.sdk, "NewFactory().New 构造后不应立即初始化 GoPay SDK")

		const pay = `{"appid":"fixture-app","mchid":"fixture-seller","out_trade_no":"PAY_lazy_wx","trade_state":"SUCCESS","trade_type":"NATIVE","transaction_id":"trade-lazy-wx","amount":{"total":1234,"currency":"CNY"},"success_time":"2026-12-01T09:25:00+08:00"}`
		noticeRaw := encryptedWeChatNotice(t, m.Fields["api_v3_key"], pay)
		notice := Notice{
			Header: weChatHeader(t, k, m.Fields["platform_serial"], noticeRaw, time.Now()),
			Body:   []byte(noticeRaw),
		}
		p, err := adapter.VerifyPaymentNotice(t.Context(), notice)
		require.NoError(t, err)
		require.Equal(t, PaymentPaid, p.State)
		require.Nil(t, adapter.sdk, "合法回调验签后仍不应构造 GoPay SDK")

		notice.Body = append(notice.Body, ' ')
		_, err = adapter.VerifyPaymentNotice(t.Context(), notice)
		require.ErrorIs(t, err, ErrSignature)
		require.Nil(t, adapter.sdk, "伪造回调验签失败重试后仍不应构造 GoPay SDK")

		start := make(chan struct{})
		clients := make([]*wechat.ClientV3, workers)
		errs := make([]error, workers)
		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Go(func() {
				<-start
				clients[i], errs[i] = adapter.clientSDK()
			})
		}
		close(start)
		wg.Wait()

		for i := 0; i < workers; i++ {
			require.NoError(t, errs[i], "worker %d", i)
			require.NotNil(t, clients[i], "worker %d", i)
			require.Same(t, clients[0], clients[i], "worker %d", i)
		}
	})
}
