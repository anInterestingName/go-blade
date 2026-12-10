// Package channel 限制后台配置的支付网关出站连接。
package channel

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"time"
)

const gatewayProbeTimeout = 4 * time.Second

var epayNonPublicRanges = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"), netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"), netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"), netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"), netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"), netip.MustParsePrefix("2001::/23"),
	netip.MustParsePrefix("2001:db8::/32"), netip.MustParsePrefix("2002::/16"),
}

var epayPublicIPv6 = netip.MustParsePrefix("2000::/3")

func publicPaymentIP(addr netip.Addr) bool {
	ip := addr.Unmap()
	if !ip.IsGlobalUnicast() || ip.IsPrivate() || (ip.Is6() && !epayPublicIPv6.Contains(ip)) {
		return false
	}
	for _, prefix := range epayNonPublicRanges {
		if prefix.Contains(ip) {
			return false
		}
	}
	return true
}

// GatewayEndpoint 返回指定支付渠道对应的规范化 HTTPS 网关基地址。
func GatewayEndpoint(provider, gatewayURL string) (string, error) {
	switch provider {
	case Alipay:
		return "https://openapi.alipay.com", nil
	case WeChat:
		return "https://api.mch.weixin.qq.com", nil
	case Allinpay:
		return "https://vsp.allinpay.com", nil
	case Epay, EpayV2:
		return NormalizeEpayGateway(gatewayURL)
	default:
		return "", ErrUnsupported
	}
}

// ProbeGatewayTLS 校验 HTTPS 网关地址，并经公网 443 SSRF 隔离拨号器执行 TLS 握手（不发起 HTTP 重定向）。
func ProbeGatewayTLS(ctx context.Context, rawURL string) error {
	dialer := &net.Dialer{Timeout: gatewayProbeTimeout}
	lookup := func(lookupCtx context.Context, host string) ([]netip.Addr, error) {
		return net.DefaultResolver.LookupNetIP(lookupCtx, "ip", host)
	}
	return probeGatewayTLSWith(ctx, rawURL, lookup, dialer.DialContext, nil)
}

func probeGatewayTLSWith(
	ctx context.Context,
	rawURL string,
	lookup func(context.Context, string) ([]netip.Addr, error),
	dial func(context.Context, string, string) (net.Conn, error),
	baseTLS *tls.Config,
) error {
	if ctx == nil {
		return ErrRequest
	}
	normalized, err := NormalizeEpayGateway(rawURL)
	if err != nil {
		return ErrRequest
	}
	u, ok := secureURL(normalized)
	if !ok {
		return ErrRequest
	}
	host := strings.ToLower(u.Hostname())
	if strings.HasPrefix(host, ".") || strings.Contains(host, "..") {
		return ErrRequest
	}

	probeCtx, cancel := context.WithTimeout(ctx, gatewayProbeTimeout)
	defer cancel()

	conn, err := dialPublic443With(probeCtx, lookup, dial, "tcp", net.JoinHostPort(host, "443"))
	if err != nil {
		if errors.Is(err, ErrRequest) {
			return ErrRequest
		}
		if probeCtx.Err() != nil {
			return probeCtx.Err()
		}
		return ErrUnknown
	}
	var cfg *tls.Config
	if baseTLS != nil {
		cfg = baseTLS.Clone()
	} else {
		cfg = &tls.Config{}
	}
	cfg.ServerName = host
	if cfg.MinVersion == 0 {
		cfg.MinVersion = tls.VersionTLS12
	}
	tlsConn := tls.Client(conn, cfg)
	defer func() { _ = tlsConn.Close() }()
	if err := tlsConn.HandshakeContext(probeCtx); err != nil {
		if probeCtx.Err() != nil {
			return probeCtx.Err()
		}
		return ErrUnknown
	}
	return nil
}

func dialPublic443With(
	ctx context.Context,
	lookup func(context.Context, string) ([]netip.Addr, error),
	dial func(context.Context, string, string) (net.Conn, error),
	network, address string,
) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil || port != "443" {
		return nil, ErrRequest
	}
	addresses, err := lookup(ctx, host)
	if err != nil || len(addresses) == 0 {
		return nil, ErrUnknown
	}
	for _, ip := range addresses {
		if !publicPaymentIP(ip) {
			return nil, ErrRequest
		}
	}
	for _, ip := range addresses {
		conn, err := dial(ctx, network, net.JoinHostPort(ip.String(), port))
		if err == nil {
			return conn, nil
		}
	}
	return nil, ErrUnknown
}

func epayTransport() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.Proxy = nil
	t.MaxIdleConnsPerHost = channelMaxIdleConnsPerHost
	if t.MaxIdleConns < channelMinMaxIdleConns {
		t.MaxIdleConns = channelMinMaxIdleConns
	}
	dialer := &net.Dialer{Timeout: gatewayProbeTimeout, KeepAlive: 30 * time.Second}
	lookup := func(lookupCtx context.Context, host string) ([]netip.Addr, error) {
		return net.DefaultResolver.LookupNetIP(lookupCtx, "ip", host)
	}
	t.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		return dialPublic443With(ctx, lookup, dialer.DialContext, network, address)
	}
	return t
}
