// Package serviceboot 统一服务实例的 Nacos 注册地址规则。
package serviceboot

import (
	"fmt"
	"net/netip"
	"os"
	"strings"

	"github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/discovery"
)

const instanceIPEnv = "NACOS_INSTANCE_IP"

// Instance 使用实际监听端口和部署网络地址生成 Nacos 实例描述。
func Instance(logicalName, address string, nc config.NacosConfig, metadata map[string]string) (discovery.Instance, error) {
	name := discovery.ServiceName(logicalName)
	host, port, err := discovery.ParseAddressAndPort(address)
	if err != nil {
		return discovery.Instance{}, fmt.Errorf("%s Nacos 注册: %w", name, err)
	}
	ip, err := registrationIP(host, strings.TrimSpace(os.Getenv(instanceIPEnv)), nc.ServerConfigs)
	if err != nil {
		return discovery.Instance{}, fmt.Errorf("%s Nacos 注册: %w", name, err)
	}
	return discovery.Instance{ServiceName: name, IP: ip.String(), Port: port, Group: nc.Group, Metadata: metadata}, nil
}

func registrationIP(host, suppliedIP string, servers []config.ServerConfig) (netip.Addr, error) {
	bound := hostIP(host)
	if host != "" && !bound.IsUnspecified() && !registrableIP(bound) {
		return netip.Addr{}, fmt.Errorf("监听主机 %q 必须是可注册的 IP、localhost 或通配地址", host)
	}
	if suppliedIP != "" {
		ip, err := netip.ParseAddr(suppliedIP)
		ip = ip.Unmap()
		if err != nil || !registrableIP(ip) {
			return netip.Addr{}, fmt.Errorf("%s 必须是可注册的 IP", instanceIPEnv)
		}
		if registrableIP(bound) && bound != ip {
			return netip.Addr{}, fmt.Errorf("%s 与监听地址 %s 不一致", instanceIPEnv, bound)
		}
		return ip, nil
	}
	if registrableIP(bound) {
		return bound, nil
	}
	if ip := localRegistryIP(servers); ip.IsValid() {
		return ip, nil
	}
	return netip.Addr{}, fmt.Errorf("通配监听需要由部署环境通过 %s 提供实例地址", instanceIPEnv)
}

func registrableIP(ip netip.Addr) bool {
	return ip.Zone() == "" && (ip.IsLoopback() || ip.IsGlobalUnicast())
}

func hostIP(host string) netip.Addr {
	if strings.EqualFold(host, "localhost") {
		return netip.AddrFrom4([4]byte{127, 0, 0, 1})
	}
	ip, _ := netip.ParseAddr(host)
	return ip.Unmap()
}

func localRegistryIP(servers []config.ServerConfig) netip.Addr {
	var address netip.Addr
	for _, server := range servers {
		ip := hostIP(server.IPAddr)
		if !ip.IsLoopback() {
			return netip.Addr{}
		}
		if !address.IsValid() {
			address = ip
		}
	}
	return address
}
