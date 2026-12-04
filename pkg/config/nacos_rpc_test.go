// Package config 验证内网 RPC 凭据经 Nacos HTTP API 只读加载。
package config

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestLoadRPCSecurity 验证服务只能加载约定的配置和自己的凭据，读取失败时拒绝回退。
func TestLoadRPCSecurity(t *testing.T) {
	requested := make(chan string, 4)
	wantShared := `{"issuer":"https://issuer.test/"}`
	wantCredential := `{"clientSecret":"fixture"}`
	var denyCredential atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/nacos/v3/auth/user/login":
			if r.Method != http.MethodPost || r.FormValue("username") != "runtime" || r.FormValue("password") != "fixture" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]string{"accessToken": "test-token"})
		case "/nacos/v3/client/cs/config":
			q := r.URL.Query()
			if r.Header.Get("Authorization") != "Bearer test-token" || q.Get("namespaceId") != "dev-go" || q.Get("groupName") != "BLADE_RPC" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			id := q.Get("dataId")
			requested <- id
			content := wantShared
			if id == "gateway-rpc-credential.json" {
				if denyCredential.Load() {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				content = wantCredential
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]string{"content": content}})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)

	endpoint, err := url.Parse(server.URL)
	require.NoError(t, err)
	host, port, err := net.SplitHostPort(endpoint.Host)
	require.NoError(t, err)
	p, err := strconv.ParseUint(port, 10, 64)
	require.NoError(t, err)
	nc := NacosConfig{
		ServerConfigs:     []ServerConfig{{IPAddr: host, Port: p}},
		ClientConfig:      ClientConfig{NamespaceID: "dev-go", Username: "runtime", Password: "fixture"},
		strictServiceName: "gateway-api",
	}
	shared, owned, err := LoadRPCSecurity(t.Context(), nc, "gateway")
	require.NoError(t, err)
	require.Nil(t, shared)
	require.Nil(t, owned)
	require.Empty(t, requested)

	nc.rpcSecurityGroup = "BLADE_RPC"
	shared, owned, err = LoadRPCSecurity(t.Context(), nc, "gateway")
	require.NoError(t, err)
	require.Equal(t, wantShared, string(shared))
	require.Equal(t, wantCredential, string(owned))
	require.Len(t, requested, 2)
	require.Equal(t, "blade-rpc-security.json", <-requested)
	require.Equal(t, "gateway-rpc-credential.json", <-requested)

	_, _, err = LoadRPCSecurity(t.Context(), nc, "system")
	require.ErrorContains(t, err, "服务名不匹配")

	denyCredential.Store(true)
	shared, owned, err = LoadRPCSecurity(t.Context(), nc, "gateway")
	require.ErrorContains(t, err, "gateway-rpc-credential.json")
	require.Nil(t, shared)
	require.Nil(t, owned)

	nc.ServerConfigs[0].IPAddr = "nacos.example.test"
	_, _, err = LoadRPCSecurity(t.Context(), nc, "gateway")
	require.ErrorContains(t, err, "HTTPS")
}

// TestLoadRPCSecurityProfileProtocolMatrix 验证 dev/test/prod 下的 Nacos HTTP/HTTPS 地址策略。
func TestLoadRPCSecurityProfileProtocolMatrix(t *testing.T) {
	origLookup := lookupNetIP
	t.Cleanup(func() { lookupNetIP = origLookup })
	lookupNetIP = func(_ context.Context, host string) ([]netip.Addr, error) {
		switch host {
		case "nacos":
			return []netip.Addr{netip.MustParseAddr("172.20.0.5")}, nil
		case "nacos-public.example":
			return []netip.Addr{netip.MustParseAddr("8.8.8.8")}, nil
		case "nacos-mixed.example":
			return []netip.Addr{netip.MustParseAddr("10.0.0.5"), netip.MustParseAddr("1.1.1.1")}, nil
		default:
			return nil, &net.DNSError{Name: host, Err: "no such host"}
		}
	}

	// 验证 dev 环境下允许回环、RFC1918/ULA 私有 IP 与解析至私有 IP 的服务名，拒绝公网 IP 与解析至公网的主机
	require.NoError(t, ValidateDevPlaintextHost(t.Context(), "127.0.0.1"))
	require.NoError(t, ValidateDevPlaintextHost(t.Context(), "localhost"))
	require.NoError(t, ValidateDevPlaintextHost(t.Context(), "::1"))
	require.NoError(t, ValidateDevPlaintextHost(t.Context(), "10.0.0.5"))
	require.NoError(t, ValidateDevPlaintextHost(t.Context(), "172.16.10.2"))
	require.NoError(t, ValidateDevPlaintextHost(t.Context(), "192.168.1.20"))
	require.NoError(t, ValidateDevPlaintextHost(t.Context(), "fd00::10"))
	require.NoError(t, ValidateDevPlaintextHost(t.Context(), "nacos"))
	require.Error(t, ValidateDevPlaintextHost(t.Context(), "8.8.8.8"))
	require.Error(t, ValidateDevPlaintextHost(t.Context(), "169.254.169.254"))
	require.Error(t, ValidateDevPlaintextHost(t.Context(), "nacos-public.example"))
	require.Error(t, ValidateDevPlaintextHost(t.Context(), "nacos-mixed.example"))
	require.Error(t, ValidateDevPlaintextHost(t.Context(), "unresolvable.invalid"))

	// 使用指向回环地址的私有模拟域名验证 dev 完整 HTTP 拉取流程（且依然校验 Nacos 用户名密码）
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/nacos/v3/auth/user/login":
			_ = json.NewEncoder(w).Encode(map[string]string{"accessToken": "dev-tok"})
		case "/nacos/v3/client/cs/config":
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]string{"content": `{"ok":true}`}})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	endpoint, err := url.Parse(server.URL)
	require.NoError(t, err)
	loopHost, portStr, err := net.SplitHostPort(endpoint.Host)
	require.NoError(t, err)
	port, err := strconv.ParseUint(portStr, 10, 64)
	require.NoError(t, err)
	lookupNetIP = func(_ context.Context, host string) ([]netip.Addr, error) {
		if host == "nacos-dev-alias" {
			return []netip.Addr{netip.MustParseAddr(loopHost)}, nil
		}
		if host == "nacos-public.example" {
			return []netip.Addr{netip.MustParseAddr("8.8.8.8")}, nil
		}
		return nil, &net.DNSError{Name: host, Err: "no such host"}
	}

	devNC := NacosConfig{
		Profile:           ProfileDev,
		ServerConfigs:     []ServerConfig{{IPAddr: "nacos-dev-alias", Port: port, Scheme: "http"}},
		ClientConfig:      ClientConfig{NamespaceID: "dev-go", Username: "nacos", Password: "secret"},
		DataID:            "gateway-api-dev.yaml",
		strictServiceName: "gateway-api",
		rpcSecurityGroup:  "BLADE_RPC",
	}
	shared, cred, err := LoadRPCSecurity(t.Context(), devNC, "gateway")
	require.NoError(t, err)
	require.Equal(t, `{"ok":true}`, string(shared))
	require.Equal(t, `{"ok":true}`, string(cred))

	// dev 下缺少 Nacos 鉴权凭据仍拒绝
	noAuthNC := devNC
	noAuthNC.ClientConfig.Password = ""
	_, _, err = LoadRPCSecurity(t.Context(), noAuthNC, "gateway")
	require.ErrorContains(t, err, "身份")

	// dev 下公网 IP 或解析到公网 IP 的主机拒绝 HTTP
	for _, pubHost := range []string{"8.8.8.8", "nacos-public.example"} {
		pubNC := devNC
		pubNC.ServerConfigs = []ServerConfig{{IPAddr: pubHost, Port: 8848, Scheme: "http"}}
		_, _, err = LoadRPCSecurity(t.Context(), pubNC, "gateway")
		require.ErrorContains(t, err, "dev 环境仅允许通过 HTTP 读取回环或私有内网")
	}

	// test / prod / 未声明 Profile 对私有内网 IP 与非回环域名均强制 HTTPS
	for _, profile := range []string{"", ProfileTest, ProfileProd} {
		for _, host := range []string{"10.0.0.5", "192.168.1.10", "nacos-dev-alias"} {
			strictNC := devNC
			strictNC.Profile = profile
			strictNC.ServerConfigs = []ServerConfig{{IPAddr: host, Port: 8848, Scheme: "http"}}
			_, _, err = LoadRPCSecurity(t.Context(), strictNC, "gateway")
			require.ErrorContains(t, err, "HTTPS", "profile=%q host=%q 应强制 HTTPS", profile, host)
		}
	}

	// 验证 HTTP_PROXY 环境变量不会劫持 LoadRPCSecurity 请求或绕过私有内网拨号策略
	var proxyHit atomic.Bool
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHit.Store(true)
		http.Error(w, "proxy must not be used", http.StatusBadGateway)
	}))
	t.Cleanup(proxySrv.Close)
	t.Setenv("HTTP_PROXY", proxySrv.URL)
	t.Setenv("HTTPS_PROXY", proxySrv.URL)
	t.Setenv("NO_PROXY", "")

	shared, cred, err = LoadRPCSecurity(t.Context(), devNC, "gateway")
	require.NoError(t, err)
	require.Equal(t, `{"ok":true}`, string(shared))
	require.Equal(t, `{"ok":true}`, string(cred))
	require.False(t, proxyHit.Load(), "LoadRPCSecurity 不得经由环境变量代理转发")
}
