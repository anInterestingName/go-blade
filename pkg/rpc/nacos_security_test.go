// Package rpc 验证 Nacos 提供的安全配置与文件配置复用相同规则。
package rpc

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestConfigureNacosSecurity 验证证书、机器凭据和方法授权能直接从内存装配。
func TestConfigureNacosSecurity(t *testing.T) {
	previousTransport := processTransport.Load()
	previousMachine := processMachine.Load()
	t.Cleanup(func() {
		processTransport.Store(previousTransport)
		processMachine.Store(previousMachine)
	})
	caFile, certFile, keyFile := transportFixture(t, "service-system", false)
	ca, err := os.ReadFile(caFile)
	require.NoError(t, err)
	cert, err := os.ReadFile(certFile)
	require.NoError(t, err)
	key, err := os.ReadFile(keyFile)
	require.NoError(t, err)
	settings, err := json.Marshal(map[string]any{
		"CA":     string(ca),
		"Issuer": "https://issuer.test/",
		"Policies": []machineRule{{
			Target: "system", Methods: []string{"/system.v1.SystemService/GetUser"},
			Scope: "blade.rpc.system.identity", Callers: []string{"gateway"}, Identity: "user",
		}},
		"Clients": map[string]string{"gateway": "gateway-machine"},
	})
	require.NoError(t, err)
	system, err := json.Marshal(map[string]string{"Certificate": string(cert), "PrivateKey": string(key)})
	require.NoError(t, err)
	t.Setenv("BLADE_RPC_CA_FILE", "file-that-does-not-exist")
	require.NoError(t, ConfigureNacosSecurity("system", true, settings, system))
	require.NotNil(t, processTransport.Load().server)
	require.Nil(t, processMachine.Load().token)

	require.Error(t, ConfigureNacosSecurity("desk", true, settings, system))
	require.ErrorContains(t, ConfigureNacosSecurity("gateway", false, settings, []byte("{}")), "缺少 OAuth2")
	require.Equal(t, "system", processMachine.Load().service)
	require.NoError(t, ConfigureNacosSecurity("gateway", false, settings, []byte(`{"ClientSecret":"fixture"}`)))
	require.Nil(t, processTransport.Load().server)
	require.Equal(t, "gateway-machine", processMachine.Load().token.clientID)
}
