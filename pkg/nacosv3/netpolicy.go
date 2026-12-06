// Package nacosv3 提供统一的 Nacos v3 HTTP/HTTPS 客户端与环境分级网络边界策略。
package nacosv3

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"strings"
)

// LookupNetIPFunc 抽象主机名 DNS 解析函数，便于在测试中注入可控解析结果。
type LookupNetIPFunc func(ctx context.Context, host string) ([]netip.Addr, error)

func defaultLookupNetIP(ctx context.Context, host string) ([]netip.Addr, error) {
	return net.DefaultResolver.LookupNetIP(ctx, "ip", host)
}

func cleanHost(host string) string {
	h := strings.TrimSpace(host)
	if strings.HasPrefix(h, "[") && strings.HasSuffix(h, "]") {
		h = h[1 : len(h)-1]
	}
	return strings.TrimSuffix(h, ".")
}

// IsLoopbackHost 报告给定主机名或 IP 字面量是否为本机回环地址（localhost、127.0.0.0/8 或 ::1）。
func IsLoopbackHost(host string) bool {
	h := cleanHost(host)
	if h == "" {
		return false
	}
	if strings.EqualFold(h, "localhost") {
		return true
	}
	addr, err := netip.ParseAddr(h)
	if err != nil {
		return false
	}
	return addr.Unmap().IsLoopback()
}

// IsPrivateOrLoopbackIP 报告给定 IP 是否属于本机回环或 RFC1918 / RFC4193 ULA 私有内网网段。
// 显式排除链路本地地址（169.254.0.0/16、fe80::/10）及全部公网地址，防止 SSRF 与明文外泄。
func IsPrivateOrLoopbackIP(addr netip.Addr) bool {
	if !addr.IsValid() {
		return false
	}
	u := addr.Unmap()
	return u.IsLoopback() || u.IsPrivate()
}

// ValidateDevPlaintextHost 校验 dev 环境下允许明文通信的目标主机，仅放行回环与私有内网地址。
func ValidateDevPlaintextHost(ctx context.Context, host string) error {
	return ValidateDevPlaintextHostWithLookup(ctx, host, nil)
}

// ValidateDevPlaintextHostWithLookup 使用指定的 DNS 解析函数校验 dev 环境下允许明文通信的目标主机。
func ValidateDevPlaintextHostWithLookup(ctx context.Context, host string, lookup LookupNetIPFunc) error {
	if lookup == nil {
		lookup = defaultLookupNetIP
	}
	h := cleanHost(host)
	if h == "" {
		return fmt.Errorf("dev 明文策略拒绝空主机地址")
	}
	if IsLoopbackHost(h) {
		return nil
	}
	if addr, err := netip.ParseAddr(h); err == nil {
		if IsPrivateOrLoopbackIP(addr) {
			return nil
		}
		return fmt.Errorf("dev 明文策略拒绝公网或非私有地址 %q", host)
	}
	addrs, err := lookup(ctx, h)
	if err != nil || len(addrs) == 0 {
		return fmt.Errorf("dev 明文策略无法将主机 %q 解析为私有内网地址", host)
	}
	for _, addr := range addrs {
		if !IsPrivateOrLoopbackIP(addr) {
			return fmt.Errorf("dev 明文策略拒绝解析至公网地址的主机 %q", host)
		}
	}
	return nil
}

// NewDevPrivateDialContext 返回在建连阶段强制校验目标 IP 属于回环或私有内网的 DialContext 函数。
func NewDevPrivateDialContext(base *net.Dialer) func(ctx context.Context, network, addr string) (net.Conn, error) {
	return NewDevPrivateDialContextWithLookup(base, nil)
}

// NewDevPrivateDialContextWithLookup 使用指定的 DNS 解析函数构造建连阶段防重绑定 DialContext。
func NewDevPrivateDialContextWithLookup(base *net.Dialer, lookup LookupNetIPFunc) func(ctx context.Context, network, addr string) (net.Conn, error) {
	if base == nil {
		base = &net.Dialer{}
	}
	if lookup == nil {
		lookup = defaultLookupNetIP
	}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, fmt.Errorf("dev 明文连接地址无效 %q: %w", addr, err)
		}
		h := cleanHost(host)
		if h == "" {
			return nil, fmt.Errorf("dev 明文策略拒绝空主机地址")
		}
		if ip, parseErr := netip.ParseAddr(h); parseErr == nil {
			if !IsPrivateOrLoopbackIP(ip) {
				return nil, fmt.Errorf("dev 明文策略拒绝连接公网或非私有地址 %q", host)
			}
			return base.DialContext(ctx, network, net.JoinHostPort(ip.Unmap().String(), port))
		}
		addrs, err := lookup(ctx, h)
		if err != nil || len(addrs) == 0 {
			return nil, fmt.Errorf("dev 明文策略无法将主机 %q 解析为私有内网地址", host)
		}
		for _, ip := range addrs {
			if !IsPrivateOrLoopbackIP(ip) {
				return nil, fmt.Errorf("dev 明文策略拒绝连接解析至公网地址的主机 %q", host)
			}
		}
		var lastErr error
		for _, ip := range addrs {
			conn, dialErr := base.DialContext(ctx, network, net.JoinHostPort(ip.Unmap().String(), port))
			if dialErr == nil {
				return conn, nil
			}
			lastErr = dialErr
		}
		return nil, lastErr
	}
}
