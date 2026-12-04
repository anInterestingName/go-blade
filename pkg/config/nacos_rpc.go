// Package config 提供配置中心的内网 RPC 凭据加载。
package config

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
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
	base := url.URL{Scheme: server.Scheme, Host: net.JoinHostPort(server.IPAddr, strconv.FormatUint(server.Port, 10))}
	if base.Scheme == "" {
		base.Scheme = "http"
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	switch base.Scheme {
	case "https":
	case "http":
		if nc.IsDevProfile() {
			if err := ValidateDevPlaintextHost(ctx, server.IPAddr); err != nil {
				return nil, nil, fmt.Errorf("dev 环境仅允许通过 HTTP 读取回环或私有内网 Nacos 的 RPC 凭据: %w", err)
			}
			transport.DialContext = NewDevPrivateDialContext(&net.Dialer{Timeout: timeout, KeepAlive: 30 * time.Second})
		} else if !IsLoopbackHost(server.IPAddr) {
			return nil, nil, errors.New("远程 Nacos 的 RPC 凭据必须通过 HTTPS 读取")
		}
	default:
		return nil, nil, fmt.Errorf("不支持的 Nacos 协议 %q", base.Scheme)
	}
	client := &http.Client{
		Timeout:   timeout,
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	base.Path = strings.TrimRight(server.ContextPath, "/")
	if base.Path == "" {
		base.Path = "/nacos"
	}

	form := url.Values{"username": {nc.ClientConfig.Username}, "password": {nc.ClientConfig.Password}}
	login, err := http.NewRequestWithContext(ctx, http.MethodPost, base.JoinPath("v3/auth/user/login").String(), strings.NewReader(form.Encode()))
	if err != nil {
		return nil, nil, errors.New("无法构造 Nacos 登录请求")
	}
	login.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	var identity struct {
		Token string `json:"accessToken"`
	}
	if err := readNacosJSON(client, login, &identity); err != nil || identity.Token == "" {
		return nil, nil, errors.New("Nacos 登录失败")
	}
	shared, err := readNacosRPCData(ctx, client, base, identity.Token, nc, RPCSecurityDataID)
	if err != nil {
		return nil, nil, err
	}
	credential, err := readNacosRPCData(ctx, client, base, identity.Token, nc, RPCCredentialDataID(service))
	if err != nil {
		return nil, nil, err
	}
	return shared, credential, nil
}

func readNacosRPCData(ctx context.Context, client *http.Client, base url.URL, token string, nc NacosConfig, dataID string) ([]byte, error) {
	endpoint := base.JoinPath("v3/client/cs/config")
	endpoint.RawQuery = url.Values{
		"namespaceId": {nc.ClientConfig.NamespaceID},
		"groupName":   {nc.rpcSecurityGroup},
		"dataId":      {dataID},
	}.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return nil, errors.New("无法构造 Nacos 配置请求")
	}
	req.Header.Set("Authorization", "Bearer "+token)
	var result struct {
		Code *int
		Data struct {
			Content string
		}
	}
	if err := readNacosJSON(client, req, &result); err != nil {
		return nil, fmt.Errorf("读取 %s: %w", dataID, err)
	}
	if result.Code == nil || *result.Code != 0 || strings.TrimSpace(result.Data.Content) == "" {
		return nil, fmt.Errorf("Nacos 配置 %s 缺失或不可用", dataID)
	}
	return []byte(result.Data.Content), nil
}

func readNacosJSON(client *http.Client, req *http.Request, value any) error {
	res, err := client.Do(req)
	if err != nil {
		return errors.New("Nacos 请求失败")
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("Nacos 返回 HTTP %d", res.StatusCode)
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, 2<<20)).Decode(value); err != nil {
		return errors.New("Nacos 响应格式无效")
	}
	return nil
}
