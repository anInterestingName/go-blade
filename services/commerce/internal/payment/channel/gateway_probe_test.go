// Package channel 验证支付网关规范化地址解析与公网 443 SSRF 隔离 TLS 握手探针。
package channel

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"math/big"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestGatewayEndpoint 验证各渠道官方网关与易支付规范化地址解析。
func TestGatewayEndpoint(t *testing.T) {
	cases := []struct {
		name       string
		provider   string
		gatewayURL string
		want       string
		wantErr    error
	}{
		{name: "alipay", provider: Alipay, want: "https://openapi.alipay.com"},
		{name: "wechat", provider: WeChat, want: "https://api.mch.weixin.qq.com"},
		{name: "allinpay", provider: Allinpay, want: "https://vsp.allinpay.com"},
		{name: "epay_normalized", provider: Epay, gatewayURL: "https://PAY.Example.com/epay/", want: "https://pay.example.com/epay"},
		{name: "epay_http_rejected", provider: Epay, gatewayURL: "http://pay.example.com", wantErr: ErrCredentials},
		{name: "epay_port_rejected", provider: Epay, gatewayURL: "https://pay.example.com:8443", wantErr: ErrCredentials},
		{name: "epay_ip_rejected", provider: Epay, gatewayURL: "https://127.0.0.1", wantErr: ErrCredentials},
		{name: "epay_empty_rejected", provider: Epay, gatewayURL: "", wantErr: ErrCredentials},
		{name: "epay_v2_normalized", provider: EpayV2, gatewayURL: "https://V2.Example.com/epay/", want: "https://v2.example.com/epay"},
		{name: "epay_v2_http_rejected", provider: EpayV2, gatewayURL: "http://v2.example.com", wantErr: ErrCredentials},
		{name: "epay_v2_port_rejected", provider: EpayV2, gatewayURL: "https://v2.example.com:443", wantErr: ErrCredentials},
		{name: "epay_v2_ip_rejected", provider: EpayV2, gatewayURL: "https://10.0.0.1", wantErr: ErrCredentials},
		{name: "epay_v2_empty_rejected", provider: EpayV2, gatewayURL: "", wantErr: ErrCredentials},
		{name: "unknown_provider", provider: "UNKNOWN", wantErr: ErrUnsupported},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := GatewayEndpoint(tc.provider, tc.gatewayURL)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				require.Empty(t, got)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func startLocalTLSGateway(t *testing.T, dnsName string) (net.Listener, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: dnsName},
		DNSNames:     []string{dnsName},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	pool := x509.NewCertPool()
	pool.AddCert(cert)

	tlsCert := tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{tlsCert},
		MinVersion:   tls.VersionTLS12,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	go func() {
		for {
			conn, acceptErr := ln.Accept()
			if acceptErr != nil {
				return
			}
			go func(c net.Conn) {
				defer func() { _ = c.Close() }()
				if tc, ok := c.(*tls.Conn); ok {
					_ = tc.Handshake()
				}
			}(conn)
		}
	}()
	return ln, pool
}

// TestProbeGatewayTLS 验证 TLS 探针强制 HTTPS 域名规范、SSRF 公网 IP 过滤、443 端口、SNI 校验证书与超时分类。
func TestProbeGatewayTLS(t *testing.T) {
	// 1. URL 规范校验拦截非 HTTPS、端口、裸 IP 与非法主机名。
	badURLs := []string{
		"",
		"http://pay.example.com",
		"https://pay.example.com:443",
		"https://pay.example.com:8443",
		"https://127.0.0.1",
		"https://169.254.169.254",
		"https://1.1.1.1",
		"https://[::1]",
		"https://localhost",
		"https://.example.com",
		"https://pay..example.com",
		"https://pay.example.com?a=1",
		"https://pay.example.com#frag",
	}
	for _, raw := range badURLs {
		err := ProbeGatewayTLS(t.Context(), raw)
		require.ErrorIs(t, err, ErrRequest, raw)
	}
	require.ErrorIs(t, ProbeGatewayTLS(nil, "https://pay.example.com"), ErrRequest)

	// 2. DNS 解析返回任意非公网 IP（含混合结果）时，在拨号前即以 ErrRequest 拦截。
	ssrfSets := [][]netip.Addr{
		{netip.MustParseAddr("127.0.0.1")},
		{netip.MustParseAddr("10.0.0.8")},
		{netip.MustParseAddr("169.254.169.254")},
		{netip.MustParseAddr("::1")},
		{netip.MustParseAddr("1.1.1.1"), netip.MustParseAddr("192.168.1.1")},
	}
	for _, ips := range ssrfSets {
		dialed := false
		err := probeGatewayTLSWith(
			t.Context(),
			"https://ssrf.example.com/epay",
			func(context.Context, string) ([]netip.Addr, error) { return ips, nil },
			func(context.Context, string, string) (net.Conn, error) {
				dialed = true
				return nil, errors.New("should not dial")
			},
			nil,
		)
		require.ErrorIs(t, err, ErrRequest)
		require.False(t, dialed, "SSRF 非公网 IP 不得触发任何 TCP 拨号")
	}

	// 3. 公网解析 + 443 端口 + TLS SNI 证书校验通过。
	ln, roots := startLocalTLSGateway(t, "pay.example.com")
	var dialedAddr string
	err := probeGatewayTLSWith(
		t.Context(),
		"https://PAY.Example.com/api/",
		func(_ context.Context, host string) ([]netip.Addr, error) {
			require.Equal(t, "pay.example.com", host)
			return []netip.Addr{netip.MustParseAddr("1.1.1.1")}, nil
		},
		func(ctx context.Context, network, address string) (net.Conn, error) {
			dialedAddr = address
			var d net.Dialer
			return d.DialContext(ctx, network, ln.Addr().String())
		},
		&tls.Config{RootCAs: roots},
	)
	require.NoError(t, err)
	require.Equal(t, "1.1.1.1:443", dialedAddr)

	// 4. 证书主机名与 ServerName 不匹配或不受信任时返回 ErrUnknown。
	err = probeGatewayTLSWith(
		t.Context(),
		"https://other.example.com",
		func(context.Context, string) ([]netip.Addr, error) {
			return []netip.Addr{netip.MustParseAddr("1.1.1.1")}, nil
		},
		func(ctx context.Context, network, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, network, ln.Addr().String())
		},
		&tls.Config{RootCAs: roots},
	)
	require.ErrorIs(t, err, ErrUnknown)

	// 5. 拨号超时返回 context.DeadlineExceeded。
	shortCtx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	err = probeGatewayTLSWith(
		shortCtx,
		"https://pay.example.com",
		func(context.Context, string) ([]netip.Addr, error) {
			return []netip.Addr{netip.MustParseAddr("1.1.1.1")}, nil
		},
		func(ctx context.Context, _, _ string) (net.Conn, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
		&tls.Config{RootCAs: roots},
	)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}
