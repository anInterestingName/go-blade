// Package config 验证内网 RPC 凭据经 Nacos HTTP API 只读加载。
package config

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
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
