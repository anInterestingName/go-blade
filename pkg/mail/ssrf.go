package mail

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"strings"

	"github.com/go-blade/pkg/xerr"
)

// LookupNetIPFunc 抽象主机名 DNS 解析函数，便于在测试中模拟公网、私网及 DNS Rebinding 场景。
type LookupNetIPFunc func(ctx context.Context, host string) ([]netip.Addr, error)

func defaultLookupNetIP(ctx context.Context, host string) ([]netip.Addr, error) {
	return net.DefaultResolver.LookupNetIP(ctx, "ip", host)
}

var extraBlockedPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),     // RFC 1122 "this network"
	netip.MustParsePrefix("100.64.0.0/10"), // RFC 6598 Shared Address Space (CGNAT)
	netip.MustParsePrefix("192.0.0.0/24"),  // RFC 6890 IETF protocol assignments
	netip.MustParsePrefix("240.0.0.0/4"),   // RFC 1112 Reserved / broadcast
	netip.MustParsePrefix("255.255.255.255/32"),
	netip.MustParsePrefix("100::/64"),       // RFC 6666 Discard-Only
	netip.MustParsePrefix("64:ff9b::/96"),   // RFC 6052 Well-Known NAT64 prefix
	netip.MustParsePrefix("64:ff9b:1::/48"), // RFC 8215 Local-Use NAT64 prefix
}

func cleanTargetHost(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", xerr.NewCodeError(xerr.MailSSRFBlocked, "目标邮件主机地址不能为空")
	}
	if err := ValidateHeaderValue("host", trimmed); err != nil {
		return "", err
	}
	if strings.Contains(trimmed, "://") {
		u, err := url.Parse(trimmed)
		if err != nil || strings.TrimSpace(u.Hostname()) == "" {
			return "", xerr.NewCodeError(xerr.MailSSRFBlocked, "目标邮件地址格式无效")
		}
		trimmed = u.Hostname()
	}
	if strings.HasPrefix(trimmed, "[") && strings.HasSuffix(trimmed, "]") {
		trimmed = trimmed[1 : len(trimmed)-1]
	}
	trimmed = strings.TrimSuffix(trimmed, ".")
	if trimmed == "" || strings.ContainsAny(trimmed, " /\\") {
		return "", xerr.NewCodeError(xerr.MailSSRFBlocked, "目标邮件主机地址无效")
	}
	return trimmed, nil
}

func isLocalhostName(host string) bool {
	lower := strings.ToLower(host)
	return lower == "localhost" || strings.HasSuffix(lower, ".localhost")
}

// IsBlockedIP 报告给定 IP 是否属于禁止外连的回环、私网、链路本地、CGNAT、多播或未指定网段。
func IsBlockedIP(addr netip.Addr) bool {
	return IsBlockedIPWithOptions(addr, false)
}

// IsBlockedIPWithOptions 结合本地调试开关判断目标 IP 是否被 SSRF 策略拦截。
// 即使开启 allowLocalDebugHost，也仅放行本机回环（127.0.0.0/8, ::1），仍严格阻断链路本地（169.254.0.0/16）及私网地址。
func IsBlockedIPWithOptions(addr netip.Addr, allowLocalDebugHost bool) bool {
	if !addr.IsValid() {
		return true
	}
	u := addr.Unmap()
	if u.Zone() != "" {
		return true
	}
	if allowLocalDebugHost && u.IsLoopback() {
		return false
	}
	if u.IsLoopback() ||
		u.IsPrivate() ||
		u.IsLinkLocalUnicast() ||
		u.IsLinkLocalMulticast() ||
		u.IsMulticast() ||
		u.IsInterfaceLocalMulticast() ||
		u.IsUnspecified() {
		return true
	}
	for _, prefix := range extraBlockedPrefixes {
		if prefix.Contains(u) {
			return true
		}
	}
	return false
}

// ValidateRemoteHost 在配置保存或预检阶段解析并校验目标邮件主机，阻断一切非公网/内网/元数据地址。
func ValidateRemoteHost(ctx context.Context, hostOrOrigin string, opts DialOptions) error {
	host, err := cleanTargetHost(hostOrOrigin)
	if err != nil {
		return err
	}
	if isLocalhostName(host) && !opts.AllowLocalDebugHost {
		return xerr.NewCode(xerr.MailSSRFBlocked)
	}
	if ip, parseErr := netip.ParseAddr(host); parseErr == nil {
		if IsBlockedIPWithOptions(ip, opts.AllowLocalDebugHost) {
			return xerr.NewCode(xerr.MailSSRFBlocked)
		}
		return nil
	}
	lookup := opts.Lookup
	if lookup == nil {
		lookup = defaultLookupNetIP
	}
	addrs, err := lookup(ctx, host)
	if err != nil || len(addrs) == 0 {
		return xerr.NewCodeError(xerr.MailSSRFBlocked, fmt.Sprintf("无法解析目标邮件主机 %s", host))
	}
	for _, ip := range addrs {
		if IsBlockedIPWithOptions(ip, opts.AllowLocalDebugHost) {
			return xerr.NewCode(xerr.MailSSRFBlocked)
		}
	}
	return nil
}

// SafeDialContext 返回防 DNS Rebinding 的安全拨号函数：在建连瞬间解析全部 IP、逐一校验并直连已校验 IP 字面量。
func SafeDialContext(opts DialOptions) func(ctx context.Context, network, addr string) (net.Conn, error) {
	base := &net.Dialer{Timeout: effectiveDialTimeout(opts)}
	lookup := opts.Lookup
	if lookup == nil {
		lookup = defaultLookupNetIP
	}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		rawHost, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, &DeliveryError{
				Stage:     ErrStageSSRF,
				ErrorCode: "SSRF_INVALID_ADDR",
				Message:   "目标邮件连接地址无效",
				BizCode:   xerr.MailSSRFBlocked,
				Cause:     xerr.NewCode(xerr.MailSSRFBlocked),
			}
		}
		host, err := cleanTargetHost(rawHost)
		if err != nil {
			return nil, &DeliveryError{
				Stage:     ErrStageSSRF,
				ErrorCode: "SSRF_BLOCKED",
				Message:   xerr.MapErrMsg(xerr.MailSSRFBlocked),
				BizCode:   xerr.MailSSRFBlocked,
				Cause:     xerr.NewCode(xerr.MailSSRFBlocked),
			}
		}
		if isLocalhostName(host) && !opts.AllowLocalDebugHost {
			return nil, &DeliveryError{
				Stage:     ErrStageSSRF,
				ErrorCode: "SSRF_BLOCKED",
				Message:   xerr.MapErrMsg(xerr.MailSSRFBlocked),
				BizCode:   xerr.MailSSRFBlocked,
				Cause:     xerr.NewCode(xerr.MailSSRFBlocked),
			}
		}

		var targets []netip.Addr
		if ip, parseErr := netip.ParseAddr(host); parseErr == nil {
			if IsBlockedIPWithOptions(ip, opts.AllowLocalDebugHost) {
				return nil, &DeliveryError{
					Stage:     ErrStageSSRF,
					ErrorCode: "SSRF_BLOCKED",
					Message:   xerr.MapErrMsg(xerr.MailSSRFBlocked),
					BizCode:   xerr.MailSSRFBlocked,
					Cause:     xerr.NewCode(xerr.MailSSRFBlocked),
				}
			}
			targets = []netip.Addr{ip.Unmap()}
		} else {
			addrs, lookupErr := lookup(ctx, host)
			if lookupErr != nil || len(addrs) == 0 {
				return nil, &DeliveryError{
					Stage:      ErrStageTCPConnect,
					ErrorCode:  "DNS_RESOLVE_FAILED",
					Message:    "邮件服务器域名解析失败",
					Suggestion: "请检查主机名拼写与服务端 DNS 配置。",
					BizCode:    xerr.MailDeliveryFailed,
					Cause:      lookupErr,
				}
			}
			for _, ip := range addrs {
				if IsBlockedIPWithOptions(ip, opts.AllowLocalDebugHost) {
					return nil, &DeliveryError{
						Stage:     ErrStageSSRF,
						ErrorCode: "SSRF_BLOCKED",
						Message:   xerr.MapErrMsg(xerr.MailSSRFBlocked),
						BizCode:   xerr.MailSSRFBlocked,
						Cause:     xerr.NewCode(xerr.MailSSRFBlocked),
					}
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
		code := "TCP_CONNECT_FAILED"
		msg := "邮件服务器 TCP 连接失败"
		var netErr net.Error
		if lastErr != nil && (ctx.Err() != nil || (isNetTimeout(lastErr, &netErr))) {
			code = "TCP_TIMEOUT"
			msg = "邮件服务器 TCP 连接超时"
		}
		return nil, &DeliveryError{
			Stage:      ErrStageTCPConnect,
			ErrorCode:  code,
			Message:    msg,
			Suggestion: "请检查防火墙出站端口（587/465/443）与服务器可达性；若云主机封禁 SMTP 端口可改用 RESEND_API。",
			BizCode:    xerr.MailDeliveryFailed,
			Cause:      lastErr,
		}
	}
}

func isNetTimeout(err error, out *net.Error) bool {
	if err == nil {
		return false
	}
	if errors.As(err, out) && (*out).Timeout() {
		return true
	}
	return false
}
