// Package channel 将渠道协议转换为 Commerce 使用的收款、退款和对账事实。
package channel

import (
	"bytes"
	"crypto"
	"crypto/rsa"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/go-blade/pkg/httpclient"
	"github.com/go-pay/gopay"
	"github.com/go-pay/gopay/pkg/xhttp"
)

const maxChannelBody = 1 << 20
const maxBillBody = 16 << 20
const maxEpayClients = 64
const channelMaxIdleConnsPerHost = 64
const channelMinMaxIdleConns = 128

var chinaTime = time.FixedZone("UTC+08", 8*60*60)
var defaultChannelHTTPTransport = newChannelTransport()

func newChannelTransport() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.MaxIdleConnsPerHost = channelMaxIdleConnsPerHost
	if t.MaxIdleConns < channelMinMaxIdleConns {
		t.MaxIdleConns = channelMinMaxIdleConns
	}
	return t
}

// externalTransport 在请求发往外部支付网关前剥离内部租户与追踪头，避免泄露内部拓扑信息。
type externalTransport struct {
	base http.RoundTripper
}

func (t externalTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	cloned := req.Clone(req.Context())
	cloned.Header.Del("Blade-Tenant-Id")
	cloned.Header.Del("traceparent")
	cloned.Header.Del("tracestate")
	cloned.Header.Del("X-Trace-Id")
	base := t.base
	if base == nil {
		base = defaultChannelHTTPTransport
	}
	return base.RoundTrip(cloned)
}

// Factory 复用各渠道的 HTTP 治理配置和熔断状态。
type Factory struct {
	clients       map[string]*httpclient.Client
	epayTransport http.RoundTripper
	epayMu        sync.Mutex
	epayClients   map[string]*httpclient.Client
}

// NewFactory 创建具备 TLS 校验和禁止自动重定向的渠道客户端。
func NewFactory() *Factory {
	return newFactoryWithEpay(defaultChannelHTTPTransport, epayTransport())
}

func newFactory(transport http.RoundTripper) *Factory {
	return newFactoryWithEpay(transport, transport)
}

func newChannelHTTPClient(serviceName string, transport http.RoundTripper) *httpclient.Client {
	return httpclient.NewClient(httpclient.Config{
		ServiceName: serviceName,
		Timeout:     8 * time.Second,
		MaxRetries:  0,
	}, &http.Client{
		Timeout:       8 * time.Second,
		Transport:     externalTransport{base: transport},
		CheckRedirect: noRedirect,
	})
}

func newFactoryWithEpay(transport, epayHTTP http.RoundTripper) *Factory {
	f := &Factory{
		clients:       make(map[string]*httpclient.Client),
		epayTransport: epayHTTP,
		epayClients:   make(map[string]*httpclient.Client),
	}
	for _, name := range []string{Alipay, WeChat, Allinpay, Epay} {
		selected := transport
		if name == Epay {
			selected = epayHTTP
		}
		f.clients[name] = newChannelHTTPClient("commerce-payment-"+strings.ToLower(name), selected)
	}
	return f
}

func (f *Factory) epayClient(host string) *httpclient.Client {
	if host == "" {
		return f.clients[Epay]
	}
	f.epayMu.Lock()
	defer f.epayMu.Unlock()
	if f.epayClients == nil {
		f.epayClients = make(map[string]*httpclient.Client)
	}
	if client, ok := f.epayClients[host]; ok {
		return client
	}
	if len(f.epayClients) >= maxEpayClients {
		return f.clients[Epay]
	}
	// 保持固定 ServiceName，按网关主机隔离熔断状态且不增加监控指标基数。
	client := newChannelHTTPClient("commerce-payment-epay", f.epayTransport)
	f.epayClients[host] = client
	return client
}

var defaultFactory = NewFactory()

// New 从单个商户的当前凭据构造渠道适配器。
func New(merchant Merchant) (Adapter, error) {
	return defaultFactory.New(merchant)
}

// New 构造渠道适配器，凭据和业务身份仅在对应实例内使用。
func (f *Factory) New(merchant Merchant) (Adapter, error) {
	if err := ValidateCredentials(merchant.Provider, merchant.MerchantRef, merchant.AppRef, merchant.Fields); err != nil {
		return nil, err
	}
	client := f.clients[merchant.Provider]
	switch merchant.Provider {
	case Alipay:
		return newAlipay(merchant, client)
	case WeChat:
		return newWeChat(merchant, client)
	case Allinpay:
		return newAllinpay(merchant, client)
	case Epay, EpayV2:
		gateway, err := NormalizeEpayGateway(merchant.GatewayURL)
		if err != nil {
			return nil, err
		}
		u, err := url.Parse(gateway)
		if err != nil {
			return nil, ErrCredentials
		}
		epayHTTP := f.epayClient(strings.ToLower(u.Hostname()))
		if merchant.Provider == EpayV2 {
			return newEpayV2(merchant, epayHTTP)
		}
		return newEpay(merchant, epayHTTP)
	default:
		return nil, ErrUnsupported
	}
}

func noRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

type sdkTransport struct {
	client *httpclient.Client
	verify func(*http.Request, *http.Response) error
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func (t sdkTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	// 使用固定指标和跟踪标签，避免记录外部单号及账单下载凭据。
	resp, err := t.client.DoWithRoute(req, "/payment-channel")
	if err != nil {
		return nil, ErrUnknown
	}
	if t.verify != nil {
		if err := t.verify(req, resp); err != nil {
			_ = resp.Body.Close()
			return nil, err
		}
	}
	return resp, nil
}

func sdkClient(client *httpclient.Client, verify func(*http.Request, *http.Response) error) *xhttp.Client {
	return (&xhttp.Client{
		HttpClient: &http.Client{
			Timeout:       8 * time.Second,
			Transport:     sdkTransport{client: client, verify: verify},
			CheckRedirect: noRedirect,
		},
	}).SetBodySize(16)
}

func readChannelResponse(resp *http.Response, maxSize int64) ([]byte, error) {
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxSize+1))
	if err != nil || int64(len(body)) > maxSize {
		return nil, ErrUnknown
	}
	return body, nil
}

func signedResponseBody(resp *http.Response) ([]byte, error) {
	body, err := readChannelResponse(resp, maxChannelBody)
	if err == nil {
		resp.Body = io.NopCloser(bytes.NewReader(body))
	}
	return body, err
}

func verifyRSA(key *rsa.PublicKey, hash crypto.Hash, data, signature string) bool {
	raw, err := base64.StdEncoding.Strict().DecodeString(signature)
	if err != nil {
		return false
	}
	var digest []byte
	switch hash {
	case crypto.SHA1:
		sum := sha1.Sum([]byte(data))
		digest = sum[:]
	case crypto.SHA256:
		sum := sha256.Sum256([]byte(data))
		digest = sum[:]
	default:
		return false
	}
	return rsa.VerifyPKCS1v15(key, hash, digest, raw) == nil
}

func secureURL(value string) (*url.URL, bool) {
	u, err := url.Parse(value)
	return u, err == nil && u.Scheme == "https" && u.Hostname() != "" && u.Port() == "" && u.User == nil && u.Fragment == ""
}

func providerURL(raw string, hosts ...string) (*url.URL, bool) {
	u, ok := secureURL(raw)
	if !ok {
		return nil, false
	}
	for _, host := range hosts {
		if strings.EqualFold(u.Hostname(), host) {
			return u, true
		}
	}
	return nil, false
}

func channelError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ErrSignature), errors.Is(err, gopay.VerifySignatureErr):
		return ErrSignature
	case errors.Is(err, ErrMismatch):
		return ErrMismatch
	default:
		// GoPay 可能在错误中包含完整报文，调用方只接收稳定分类。
		return ErrUnknown
	}
}
