// Package httputil 提供共享的远程端点 SSRF 校验与防 DNS 重绑定拨号能力。
package httputil

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/go-blade/pkg/xerr"
)

const defaultRemoteDialTimeout = 10 * time.Second

// LookupNetIPFunc 抽象主机名 DNS 解析函数，便于在测试中模拟公网、私网及 DNS Rebinding 场景。
type LookupNetIPFunc func(ctx context.Context, host string) ([]netip.Addr, error)

func defaultLookupNetIP(ctx context.Context, host string) ([]netip.Addr, error) {
	return net.DefaultResolver.LookupNetIP(ctx, "ip", host)
}

// RemoteEndpointOptions 控制远程 HTTP(S) 端点的 SSRF 校验与拨号边界。
type RemoteEndpointOptions struct {
	// AllowPrivateEndpoint 允许回环和 RFC1918/ULA 私网地址，仍硬阻断云元数据、链路本地、未指定与多播地址。
	AllowPrivateEndpoint bool
	// AllowedEndpointHosts 服务端静态允许的内网/回环端点主机列表（支持 host 或 host:port，如 "minio:9000"）。
	AllowedEndpointHosts []string
	// DialTimeout 单次 TCP 拨号超时时间（<=0 时使用默认 10s）。
	DialTimeout time.Duration
	// Lookup 自定义 DNS 解析函数；为空时使用 net.DefaultResolver。
	Lookup LookupNetIPFunc
	// SkipDNSLookup 跳过本地 DNS 解析（适用于配置了显式出站代理的场景）；仍执行 URL 格式、localhost 与 IP 字面量 SSRF 校验。
	SkipDNSLookup bool
	// EndpointName 错误提示中的端点名称标签；为空时默认使用 "远程端点"。
	EndpointName string
}

func endpointName(opts RemoteEndpointOptions) string {
	if name := strings.TrimSpace(opts.EndpointName); name != "" {
		return name
	}
	return "远程端点"
}

var alwaysBlockedPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),          // RFC 1122 "this network"
	netip.MustParsePrefix("100.64.0.0/10"),      // RFC 6598 Shared Address Space (CGNAT) & 云厂商内网元数据段
	netip.MustParsePrefix("192.0.0.0/24"),       // RFC 6890 IETF protocol assignments
	netip.MustParsePrefix("240.0.0.0/4"),        // RFC 1112 Reserved / broadcast
	netip.MustParsePrefix("255.255.255.255/32"), // Limited broadcast
	netip.MustParsePrefix("100::/64"),           // RFC 6666 Discard-Only
	netip.MustParsePrefix("64:ff9b::/96"),       // RFC 6052 Well-Known NAT64 prefix
	netip.MustParsePrefix("64:ff9b:1::/48"),     // RFC 8215 Local-Use NAT64 prefix
}

// IsAlwaysBlockedIP 报告给定 IP 是否属于任何环境下都必须硬阻断的高危保留网段
// （云元数据/链路本地 169.254.0.0/16 与 fe80::/10、未指定、多播、CGNAT 等）。
func IsAlwaysBlockedIP(addr netip.Addr) bool {
	if !addr.IsValid() {
		return true
	}
	u := addr.Unmap()
	if u.Zone() != "" {
		return true
	}
	if u.IsLinkLocalUnicast() ||
		u.IsLinkLocalMulticast() ||
		u.IsMulticast() ||
		u.IsInterfaceLocalMulticast() ||
		u.IsUnspecified() {
		return true
	}
	for _, prefix := range alwaysBlockedPrefixes {
		if prefix.Contains(u) {
			return true
		}
	}
	return false
}

// IsBlockedRemoteIP 结合私网放行标志判断目标 IP 是否被 SSRF 策略拦截。
// 即使 allowPrivate=true，云元数据/链路本地/未指定/多播等地址仍始终硬阻断。
func IsBlockedRemoteIP(addr netip.Addr, allowPrivate bool) bool {
	if IsAlwaysBlockedIP(addr) {
		return true
	}
	u := addr.Unmap()
	if allowPrivate {
		return false
	}
	return u.IsLoopback() || u.IsPrivate()
}

// ValidateRemoteEndpoint 在配置保存或预检阶段解析并校验远程 HTTP(S) 端点，阻断非 HTTP(S) 与 SSRF 地址。
func ValidateRemoteEndpoint(ctx context.Context, rawEndpoint string, opts RemoteEndpointOptions) error {
	if ctx == nil {
		ctx = context.Background()
	}
	name := endpointName(opts)
	parsed, host, port, err := parseRemoteEndpointURL(rawEndpoint, name)
	if err != nil {
		return err
	}
	_ = parsed

	allowPrivate := opts.AllowPrivateEndpoint || isAllowedEndpointHost(host, port, opts.AllowedEndpointHosts)
	if isLocalhostHostname(host) && !allowPrivate {
		return xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("%s禁止指向本机回环地址", name))
	}

	if ip, parseErr := netip.ParseAddr(host); parseErr == nil {
		if IsBlockedRemoteIP(ip, allowPrivate) {
			return xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("%s IP 被安全策略拦截", name))
		}
		return nil
	}

	if opts.SkipDNSLookup {
		return nil
	}

	lookup := opts.Lookup
	if lookup == nil {
		lookup = defaultLookupNetIP
	}
	addrs, err := lookup(ctx, host)
	if err != nil || len(addrs) == 0 {
		return xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("无法解析%s主机 %s", name, host))
	}
	for _, ip := range addrs {
		if IsBlockedRemoteIP(ip, allowPrivate) {
			return xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("%s解析结果包含受限内网或元数据地址", name))
		}
	}
	return nil
}

// SafeDialContext 返回防 DNS Rebinding 的安全拨号函数：
// 在建连瞬间重新解析全部 IP、逐一校验并直连已校验 IP 字面量，消除解析与建连间的时间差重绑定。
func SafeDialContext(opts RemoteEndpointOptions) func(ctx context.Context, network, addr string) (net.Conn, error) {
	timeout := opts.DialTimeout
	if timeout <= 0 {
		timeout = defaultRemoteDialTimeout
	}
	base := &net.Dialer{Timeout: timeout}
	lookup := opts.Lookup
	if lookup == nil {
		lookup = defaultLookupNetIP
	}

	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		rawHost, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, xerr.NewCodeError(xerr.RequestParamError, "目标连接地址无效")
		}
		host, err := normalizeEndpointHost(rawHost, endpointName(opts))
		if err != nil {
			return nil, err
		}

		allowPrivate := opts.AllowPrivateEndpoint || isAllowedEndpointHost(host, port, opts.AllowedEndpointHosts)
		if isLocalhostHostname(host) && !allowPrivate {
			return nil, xerr.NewCodeError(xerr.RequestParamError, "目标主机被 SSRF 安全策略拦截")
		}

		var targets []netip.Addr
		if ip, parseErr := netip.ParseAddr(host); parseErr == nil {
			if IsBlockedRemoteIP(ip, allowPrivate) {
				return nil, xerr.NewCodeError(xerr.RequestParamError, "目标 IP 被 SSRF 安全策略拦截")
			}
			targets = []netip.Addr{ip.Unmap()}
		} else {
			addrs, lookupErr := lookup(ctx, host)
			if lookupErr != nil || len(addrs) == 0 {
				return nil, fmt.Errorf("resolve remote endpoint %s failed: %w", host, lookupErr)
			}
			for _, ip := range addrs {
				if IsBlockedRemoteIP(ip, allowPrivate) {
					return nil, xerr.NewCodeError(xerr.RequestParamError, "目标主机解析包含被 SSRF 安全策略拦截的地址")
				}
				targets = append(targets, ip.Unmap())
			}
		}

		var lastErr error
		for _, ip := range targets {
			conn, dialErr := base.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
			if dialErr == nil {
				return conn, nil
			}
			lastErr = dialErr
		}
		if lastErr == nil {
			lastErr = errors.New("no reachable remote endpoint IP")
		}
		return nil, lastErr
	}
}

func parseRemoteEndpointURL(raw, name string) (*url.URL, string, string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.ContainsAny(trimmed, "\r\n\x00") {
		return nil, "", "", xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("%s格式无效", name))
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return nil, "", "", xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("%s地址解析失败", name))
	}
	scheme := strings.ToLower(strings.TrimSpace(u.Scheme))
	if (scheme != "http" && scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, "", "", xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("%s须为不含凭据或查询参数的 HTTP(S) 地址", name))
	}
	host, err := normalizeEndpointHost(u.Hostname(), name)
	if err != nil {
		return nil, "", "", err
	}
	port := strings.TrimSpace(u.Port())
	if port != "" {
		p, pErr := strconv.Atoi(port)
		if pErr != nil || p < 1 || p > 65535 {
			return nil, "", "", xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("%s端口号无效", name))
		}
	} else if scheme == "https" {
		port = "443"
	} else {
		port = "80"
	}
	return u, host, port, nil
}

func normalizeEndpointHost(raw, name string) (string, error) {
	host := strings.TrimSpace(raw)
	if strings.ContainsAny(host, "\r\n\x00 /\\") {
		return "", xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("%s主机名无效", name))
	}
	if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		host = host[1 : len(host)-1]
	}
	host = strings.TrimSuffix(strings.ToLower(host), ".")
	if host == "" {
		return "", xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("%s主机名不能为空", name))
	}
	return host, nil
}

func isLocalhostHostname(host string) bool {
	lower := strings.ToLower(strings.TrimSpace(host))
	return lower == "localhost" || strings.HasSuffix(lower, ".localhost")
}

func isAllowedEndpointHost(targetHost, targetPort string, allowed []string) bool {
	if len(allowed) == 0 || targetHost == "" {
		return false
	}
	normTarget := strings.ToLower(strings.TrimSpace(targetHost))
	for _, entry := range allowed {
		item := strings.TrimSpace(entry)
		if item == "" {
			continue
		}
		if strings.Contains(item, "://") {
			if u, err := url.Parse(item); err == nil && u.Hostname() != "" {
				p := strings.TrimSpace(u.Port())
				if p == "" {
					if strings.EqualFold(u.Scheme, "https") {
						p = "443"
					} else {
						p = "80"
					}
				}
				h, hErr := normalizeEndpointHost(u.Hostname(), "")
				if hErr == nil && h == normTarget && p == targetPort {
					return true
				}
			}
			continue
		}
		if h, p, err := net.SplitHostPort(item); err == nil {
			normHost, hErr := normalizeEndpointHost(h, "")
			if hErr == nil && normHost == normTarget && strings.TrimSpace(p) == targetPort {
				return true
			}
			continue
		}
		normHost, hErr := normalizeEndpointHost(item, "")
		if hErr == nil && normHost == normTarget {
			return true
		}
	}
	return false
}
