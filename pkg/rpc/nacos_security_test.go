// Package rpc 验证单通道 Nacos 安全装配与环境分级 TLS 策略。
package rpc

import (
	"encoding/json"
	"testing"

	"github.com/go-blade/pkg/config"
	"github.com/stretchr/testify/require"
)

// TestConfigureNacosSecurity 验证严格环境（prod/test/空）TLS 强校验与内存装配行为。
func TestConfigureNacosSecurity(t *testing.T) {
	previousTransport := processTransport.Load()
	previousMachine := processMachine.Load()
	t.Cleanup(func() {
		processTransport.Store(previousTransport)
		processMachine.Store(previousMachine)
	})
	ca, cert, key := transportFixtureBytes(t, "service-system", false)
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
	systemCred, err := json.Marshal(map[string]string{"Certificate": string(cert), "PrivateKey": string(key)})
	require.NoError(t, err)

	// prod 严格模式装配接收端与调用端
	require.NoError(t, ConfigureNacosSecurity(config.ProfileProd, "system", true, settings, systemCred))
	require.NotNil(t, processTransport.Load().server)
	require.Nil(t, processMachine.Load().token)

	// SAN 与服务名不匹配必须拒绝
	require.Error(t, ConfigureNacosSecurity(config.ProfileProd, "desk", true, settings, systemCred))
	// 发起调用的服务缺少 ClientSecret 必须拒绝，且不得覆盖既有进程状态
	require.ErrorContains(t, ConfigureNacosSecurity(config.ProfileProd, "gateway", false, settings, []byte("{}")), "缺少 OAuth2")
	require.Equal(t, "system", processMachine.Load().service)

	// 正常装配调用端
	require.NoError(t, ConfigureNacosSecurity(config.ProfileProd, "gateway", false, settings, []byte(`{"ClientSecret":"fixture"}`)))
	require.Nil(t, processTransport.Load().server)
	require.Equal(t, "gateway-machine", processMachine.Load().token.ClientID())

	// ValidateNacosSecurity 校验通过且不修改进程状态
	require.NoError(t, ValidateNacosSecurity(config.ProfileTest, "system", true, settings, systemCred))
	require.Equal(t, "gateway", processMachine.Load().service)
}

// TestConfigureNacosSecurity_GradedTLSMatrix 验证 prod/test/空/dev 下的分级 TLS 与明文主机边界矩阵。
func TestConfigureNacosSecurity_GradedTLSMatrix(t *testing.T) {
	previousTransport := processTransport.Load()
	previousMachine := processMachine.Load()
	t.Cleanup(func() {
		processTransport.Store(previousTransport)
		processMachine.Store(previousMachine)
	})
	ca, cert, key := transportFixtureBytes(t, "service-system", false)
	policies := []machineRule{{
		Target: "system", Methods: []string{"/system.v1.SystemService/GetUser"},
		Scope: "blade.rpc.system.identity", Callers: []string{"gateway"}, Identity: "user",
	}}
	clients := map[string]string{"gateway": "blade-rpc-gateway"}
	marshalShared := func(caPEM, issuer string) []byte {
		b, err := json.Marshal(map[string]any{
			"CA": caPEM, "Issuer": issuer, "Policies": policies, "Clients": clients,
		})
		require.NoError(t, err)
		return b
	}
	systemCertCred, err := json.Marshal(map[string]string{"Certificate": string(cert), "PrivateKey": string(key)})
	require.NoError(t, err)

	// 1. prod / test / 空 Profile：无证书或 http:// Issuer 一律启动失败
	for _, profile := range []string{"", config.ProfileTest, config.ProfileProd} {
		require.Error(t, ValidateNacosSecurity(profile, "system", true, marshalShared("", "https://hydra.internal/"), []byte("{}")),
			"profile=%q 无 CA 应失败", profile)
		require.Error(t, ValidateNacosSecurity(profile, "system", true, marshalShared(string(ca), "http://127.0.0.1:4444/"), systemCertCred),
			"profile=%q http:// Issuer 应失败", profile)
		require.Error(t, ValidateNacosSecurity(profile, "gateway", false, marshalShared("", "http://127.0.0.1:4444/"), []byte(`{"ClientSecret":"sec"}`)),
			"profile=%q 调用端无 CA 应失败", profile)
	}
	// 非法 Profile 或非法逻辑服务名一律失败（含 dev 免证书模式）
	require.Error(t, ValidateNacosSecurity("staging", "system", true, marshalShared(string(ca), "https://hydra.internal/"), systemCertCred))
	for _, badSvc := range []string{"", "system-api", "../system", "System"} {
		require.Error(t, ValidateNacosSecurity(config.ProfileDev, badSvc, false, marshalShared("", "http://127.0.0.1:4444/"), []byte("{}")),
			"非法逻辑服务名 %q 在 dev 明文模式应被拒绝", badSvc)
	}

	// 2. dev Profile：无证书 + 回环/私有内网 http:// Issuer 可正常装配并启用机器 JWT
	for _, devIssuer := range []string{
		"http://127.0.0.1:4444/",
		"http://localhost:4444/",
		"http://[::1]:4444/",
		"http://10.0.0.8:4444/",
		"http://172.16.0.9:4444/",
		"http://192.168.10.2:4444/",
		"http://[fd00::1]:4444/",
	} {
		shared := marshalShared("", devIssuer)
		require.NoError(t, ValidateNacosSecurity(config.ProfileDev, "system", true, shared, []byte("{}")), "issuer=%s", devIssuer)
		require.NoError(t, ValidateNacosSecurity(config.ProfileDev, "gateway", false, shared, []byte(`{"ClientSecret":"dev-secret"}`)), "issuer=%s", devIssuer)
	}

	// 3. dev Profile：主动提供完整证书与 https:// Issuer 也可正常启用 TLS
	require.NoError(t, ValidateNacosSecurity(config.ProfileDev, "system", true, marshalShared(string(ca), "https://hydra.internal/"), systemCertCred))
	// dev 下提供 CA 但接收端漏配证书仍应失败，不静默退化
	require.Error(t, ValidateNacosSecurity(config.ProfileDev, "system", true, marshalShared(string(ca), "https://hydra.internal/"), []byte("{}")))

	// 4. dev Profile：公网 IP 或非根路径/带 query 的 http:// Issuer 必须拒绝
	for _, badIssuer := range []string{
		"http://8.8.8.8:4444/",
		"http://1.1.1.1/",
		"http://169.254.169.254/",
		"http://127.0.0.1:4444/oauth",
		"http://127.0.0.1:4444/?a=1",
		"http://user:pass@127.0.0.1:4444/",
	} {
		require.Error(t, ValidateNacosSecurity(config.ProfileDev, "gateway", false, marshalShared("", badIssuer), []byte(`{"ClientSecret":"dev-secret"}`)),
			"badIssuer=%s 应被拒绝", badIssuer)
	}
}
