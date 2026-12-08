// Package test 验证网关按运行环境分级暴露基础设施端点与内网 Prometheus 指标桥接行为。
package test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/handler"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/core/service"
	"github.com/zeromicro/go-zero/rest"
)

func newTestGatewayServer(t *testing.T, cfg config.Config) (*rest.Server, *svc.ServiceContext) {
	t.Helper()
	if cfg.Auth.AccessSecret == "" {
		cfg.Auth.AccessSecret = "endpoint-exposure-test-secret-32b!"
	}
	cfg.RestConf.Host = "127.0.0.1"
	cfg.RestConf.Port = 0

	svcCtx := svc.NewServiceContext(cfg)
	t.Cleanup(svcCtx.Close)

	srv := rest.MustNewServer(cfg.RestConf)
	t.Cleanup(srv.Stop)
	handler.RegisterHandlers(srv, svcCtx)
	return srv, svcCtx
}

func doGatewayGET(srv *rest.Server, path string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, path, nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	return rec
}

func TestGatewayEndpointExposure_NonProdDefaultsExposeAll(t *testing.T) {
	nacosServers := []pkgconfig.ServerConfig{{IPAddr: "127.0.0.1", Port: 8848}}
	cases := []struct {
		name string
		cfg  config.Config
	}{
		{
			name: "zero_value_local",
			cfg:  config.Config{},
		},
		{
			name: "nacos_dev_profile",
			cfg: config.Config{
				BaseServiceConfig: pkgconfig.BaseServiceConfig{
					Nacos: pkgconfig.NacosConfig{
						Profile:       pkgconfig.ProfileDev,
						ServerConfigs: nacosServers,
					},
				},
			},
		},
		{
			name: "nacos_test_profile",
			cfg: config.Config{
				BaseServiceConfig: pkgconfig.BaseServiceConfig{
					Nacos: pkgconfig.NacosConfig{
						Profile:       pkgconfig.ProfileTest,
						ServerConfigs: nacosServers,
					},
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, _ := newTestGatewayServer(t, tc.cfg)
			for _, path := range []string{"/metrics", "/openapi.yaml", "/ping", "/healthz/live", "/healthz/ready"} {
				rec := doGatewayGET(srv, path)
				assert.Equal(t, http.StatusOK, rec.Code, "%s 在非生产环境应返回 200", path)
			}
		})
	}
}

func TestGatewayEndpointExposure_ProdFailClosedAndDynamicWhitelistHardening(t *testing.T) {
	nacosServers := []pkgconfig.ServerConfig{{IPAddr: "127.0.0.1", Port: 8848}}
	cases := []struct {
		name string
		cfg  config.Config
	}{
		{
			name: "nacos_prod_profile",
			cfg: config.Config{
				BaseServiceConfig: pkgconfig.BaseServiceConfig{
					Nacos: pkgconfig.NacosConfig{
						Profile:       pkgconfig.ProfileProd,
						ServerConfigs: nacosServers,
					},
				},
				Auth: config.AuthConfig{
					// 模拟 Nacos 历史/误配置中残留的内置基础设施端点
					Whitelist: []string{"/metrics", "/openapi.yaml", "/ping", "/blade-auth/oauth/captcha"},
				},
			},
		},
		{
			name: "mode_pro_without_nacos",
			cfg: config.Config{
				BaseServiceConfig: pkgconfig.BaseServiceConfig{
					RestConf: rest.RestConf{
						ServiceConf: service.ServiceConf{Mode: "pro"},
					},
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, svcCtx := newTestGatewayServer(t, tc.cfg)

			// 1. 业务端口关闭 /metrics、/openapi.yaml、/ping（返回标准 404）
			for _, hidden := range []string{"/metrics", "/openapi.yaml", "/ping"} {
				rec := doGatewayGET(srv, hidden)
				assert.Equal(t, http.StatusNotFound, rec.Code, "%s 在生产环境必须返回 404", hidden)
			}

			// 2. 健康探针仍保持 200 供内网容器探活
			for _, probe := range []string{"/healthz/live", "/healthz/ready"} {
				rec := doGatewayGET(srv, probe)
				assert.Equal(t, http.StatusOK, rec.Code, "%s 在生产环境应保持 200", probe)
			}

			// 3. 验证启动期白名单已协同剔除已关闭端点
			wl := svcCtx.AuthMiddleware.Whitelist()
			assert.NotContains(t, wl, "/metrics")
			assert.NotContains(t, wl, "/openapi.yaml")
			assert.NotContains(t, wl, "/ping")
			assert.Contains(t, wl, "/healthz/live")
			assert.Contains(t, wl, "/healthz/ready")

			// 4. 模拟 Nacos 动态配置热更新试图重新放行 /metrics 等路径，必须仍被剔除且保持 404
			reloaded := tc.cfg
			reloaded.Auth.Whitelist = []string{"/metrics", "/openapi.yaml", "/ping", "/blade-auth/oauth/token"}
			svcCtx.ApplyDynamicConfig(reloaded)

			updatedWL := svcCtx.AuthMiddleware.Whitelist()
			assert.NotContains(t, updatedWL, "/metrics")
			assert.NotContains(t, updatedWL, "/openapi.yaml")
			assert.NotContains(t, updatedWL, "/ping")
			assert.Contains(t, updatedWL, "/blade-auth/oauth/token")

			for _, hidden := range []string{"/metrics", "/openapi.yaml", "/ping"} {
				rec := doGatewayGET(srv, hidden)
				assert.Equal(t, http.StatusNotFound, rec.Code, "热更新后 %s 仍必须返回 404", hidden)
			}
		})
	}
}

func TestGatewayEndpointExposure_ProdExplicitOverrideAndEnvOverride(t *testing.T) {
	t.Setenv(pkgconfig.EnvGatewayExposeMetrics, "true")

	cfg := config.Config{
		BaseServiceConfig: pkgconfig.BaseServiceConfig{
			Nacos: pkgconfig.NacosConfig{
				Profile:       pkgconfig.ProfileProd,
				ServerConfigs: []pkgconfig.ServerConfig{{IPAddr: "127.0.0.1", Port: 8848}},
			},
		},
	}
	pkgconfig.ApplyEnvOverrides(&cfg)

	srv, _ := newTestGatewayServer(t, cfg)
	assert.Equal(t, http.StatusOK, doGatewayGET(srv, "/metrics").Code)
	assert.Equal(t, http.StatusNotFound, doGatewayGET(srv, "/openapi.yaml").Code)
	assert.Equal(t, http.StatusNotFound, doGatewayGET(srv, "/ping").Code)
	assert.Equal(t, http.StatusOK, doGatewayGET(srv, "/healthz/live").Code)
	assert.Equal(t, http.StatusOK, doGatewayGET(srv, "/healthz/ready").Code)
}

func TestGatewayEndpointExposure_DefaultPrometheusBridge(t *testing.T) {
	cfg := config.Config{
		BaseServiceConfig: pkgconfig.BaseServiceConfig{
			Nacos: pkgconfig.NacosConfig{
				Profile:       pkgconfig.ProfileProd,
				ServerConfigs: []pkgconfig.ServerConfig{{IPAddr: "127.0.0.1", Port: 8848}},
			},
		},
	}
	srv, _ := newTestGatewayServer(t, cfg)
	// 触发一次真实 HTTP 请求以产生 blade_http_requests_total 样本
	assert.Equal(t, http.StatusOK, doGatewayGET(srv, "/healthz/live").Code)

	require.NoError(t, metrics.RegisterToDefaultPrometheus())

	rec := httptest.NewRecorder()
	promhttp.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	assert.Contains(t, rec.Body.String(), "blade_http_requests_total")
}
