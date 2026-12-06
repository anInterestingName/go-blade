// Package config 提供配置中心的内网 RPC 凭据加载。
package config

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/go-blade/pkg/nacosv3"
)

var nacosRPCGroup = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,128}$`)

// RPCSecurityDataID 是内网 RPC 的共享配置 DataID。
const RPCSecurityDataID = "blade-rpc-security.json"

// RPCCredentialDataID 返回服务专属的内网 RPC 凭据 DataID。
func RPCCredentialDataID(service string) string {
	return service + "-rpc-credential.json"
}

// LoadRPCSecurity 从指定 Nacos 分组读取共享配置及当前服务凭据。
// 凭据通过 HTTP Client API 读取，避免 SDK 写入配置快照。
func LoadRPCSecurity(ctx context.Context, nc NacosConfig, service string) (shared, credential []byte, err error) {
	if nc.rpcSecurityGroup == "" {
		return nil, nil, nil
	}
	if len(nc.ServerConfigs) == 0 {
		return nil, nil, errors.New("加载 Nacos 内网 RPC 凭据需要 Nacos 服务地址")
	}
	if nc.ClientConfig.Username == "" || nc.ClientConfig.Password == "" {
		return nil, nil, errors.New("加载 Nacos 内网 RPC 凭据需要 Nacos 身份")
	}
	if !logicalServiceName.MatchString(service) || nc.strictServiceName != service+"-api" {
		return nil, nil, errors.New("Nacos 内网 RPC 凭据的服务名不匹配")
	}

	timeout := nc.ClientConfig.TimeoutMs
	if timeout == 0 {
		timeout = 5000
	}
	timeoutDuration := time.Duration(timeout) * time.Millisecond
	for _, server := range nc.ServerConfigs {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		shared, credential, err = readNacosRPCSecurity(ctx, timeoutDuration, nc, server, service)
		if err == nil {
			return shared, credential, nil
		}
	}
	return nil, nil, fmt.Errorf("加载 Nacos 内网 RPC 凭据失败 (group=%s, service=%s): %w", nc.rpcSecurityGroup, service, err)
}

func readNacosRPCSecurity(ctx context.Context, timeout time.Duration, nc NacosConfig, server ServerConfig, service string) ([]byte, []byte, error) {
	ep := nacosv3.ServerEndpoint{
		Scheme:      server.Scheme,
		IPAddr:      server.IPAddr,
		Port:        server.Port,
		ContextPath: server.ContextPath,
	}
	sess, err := nacosv3.Connect(ctx, ep, nc.ClientConfig.Username, nc.ClientConfig.Password, nacosv3.ClientOptions{
		IsDev:       nc.IsDevProfile(),
		Timeout:     timeout,
		LookupNetIP: lookupNetIP,
	})
	if err != nil {
		if errors.Is(err, nacosv3.ErrPlaintextHostDenied) {
			return nil, nil, fmt.Errorf("dev 环境仅允许通过 HTTP 读取回环或私有内网 Nacos 的 RPC 凭据: %w", err)
		}
		return nil, nil, err
	}

	shared, err := readNacosRPCData(ctx, sess, nc, RPCSecurityDataID)
	if err != nil {
		return nil, nil, err
	}
	credential, err := readNacosRPCData(ctx, sess, nc, RPCCredentialDataID(service))
	if err != nil {
		return nil, nil, err
	}
	return shared, credential, nil
}

func readNacosRPCData(ctx context.Context, sess *nacosv3.Session, nc NacosConfig, dataID string) ([]byte, error) {
	content, _, found, err := sess.GetClientConfig(ctx, nc.ClientConfig.NamespaceID, nc.rpcSecurityGroup, dataID)
	if err != nil {
		return nil, fmt.Errorf("读取 %s: %w", dataID, err)
	}
	if !found {
		return nil, fmt.Errorf("Nacos 配置 %s 缺失或不可用", dataID)
	}
	return content, nil
}
