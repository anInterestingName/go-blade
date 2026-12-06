// Package config 提供环境分级网络地址边界校验工具。
package config

import (
	"context"
	"net"
	"net/netip"

	"github.com/go-blade/pkg/nacosv3"
)

// lookupNetIP 封装 DNS 解析函数，便于单元测试注入可控解析结果。
var lookupNetIP = func(ctx context.Context, host string) ([]netip.Addr, error) {
	return net.DefaultResolver.LookupNetIP(ctx, "ip", host)
}

// IsLoopbackHost 报告给定主机名或 IP 字面量是否为本机回环地址（localhost、127.0.0.0/8 或 ::1）。
func IsLoopbackHost(host string) bool {
	return nacosv3.IsLoopbackHost(host)
}

// IsPrivateOrLoopbackIP 报告给定 IP 是否属于本机回环或 RFC1918 / RFC4193 ULA 私有内网网段。
// 显式排除链路本地地址（169.254.0.0/16、fe80::/10）及全部公网地址，防止 SSRF 与明文外泄。
func IsPrivateOrLoopbackIP(addr netip.Addr) bool {
	return nacosv3.IsPrivateOrLoopbackIP(addr)
}

// ValidateDevPlaintextHost 校验 dev 环境下允许明文通信的目标主机，仅放行回环与私有内网地址。
// 对于非 IP 字面量的域名（例如 Docker Compose 服务名 nacos / hydra），会通过 DNS 解析并要求全部结果均为回环或私有内网 IP。
func ValidateDevPlaintextHost(ctx context.Context, host string) error {
	return nacosv3.ValidateDevPlaintextHostWithLookup(ctx, host, lookupNetIP)
}

// NewDevPrivateDialContext 返回在建连阶段强制校验目标 IP 属于回环或私有内网的 DialContext 函数。
// 建连时直接拨号经校验后的 IP，避免 DNS Rebinding 绕过 dev 明文边界校验。
func NewDevPrivateDialContext(base *net.Dialer) func(ctx context.Context, network, addr string) (net.Conn, error) {
	return nacosv3.NewDevPrivateDialContextWithLookup(base, lookupNetIP)
}
