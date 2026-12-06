package handler

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/errorlog"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type panelManagementSystem struct{ systemv1.SystemServiceClient }

func (panelManagementSystem) GetUser(ctx context.Context, req *systemv1.GetUserRequest, _ ...grpc.CallOption) (*systemv1.GetUserResponse, error) {
	result, err := (vpnSystemMock{}).GetUser(ctx, req)
	if !req.IdentityOnly && req.UserId == 2 {
		result.Permissions = []string{v1.PermissionPanelEdit, v1.PermissionPanelView}
	}
	return result, err
}

type panelManagementClient struct {
	v1.VPNServiceClient
	input   *v1.SavePanelRequest
	listReq *v1.ListPanelsRequest
	err     error
}

func (client *panelManagementClient) ListPanels(_ context.Context, req *v1.ListPanelsRequest, _ ...grpc.CallOption) (*v1.ListPanelsResponse, error) {
	client.listReq = req
	return &v1.ListPanelsResponse{
		Current:      req.GetCurrent(),
		Size:         req.GetSize(),
		Total:        1,
		StatusCounts: &v1.PanelStatusCounts{All: 5, Connected: 3, Alert: 1, Disabled: 1},
		Records: []*v1.PanelView{{
			Id: 9007199254740993, Revision: 1, Key: "hk", Name: "HK", Origin: "https://panel.example", Enabled: true,
		}},
	}, nil
}

func (client *panelManagementClient) SavePanel(_ context.Context, req *v1.SavePanelRequest, _ ...grpc.CallOption) (*v1.PanelView, error) {
	client.input = req
	if client.err != nil {
		return nil, client.err
	}
	return &v1.PanelView{Id: 9007199254740993, Revision: 1, Key: req.Key, MaskedUsername: "******", CredentialsSet: true}, nil
}

// TestVPNPanelSavePrivacy 验证动作权限及凭据不进入审计、错误采集、链路和响应。
func TestVPNPanelSavePrivacy(t *testing.T) {
	previous := otel.GetTracerProvider()
	spans := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		otel.SetTracerProvider(previous)
		_ = provider.Shutdown(context.Background())
	})
	c := config.Config{Auth: config.AuthConfig{AccessSecret: "fixture-vpn-panel-audit-secret"}}
	s := svc.NewServiceContext(c)
	t.Cleanup(s.Close)
	client := &panelManagementClient{}
	s.SystemClient, s.VPNClient = panelManagementSystem{}, client
	audit, failures := auditlog.NewMemoryRecorder(), errorlog.NewMemoryRecorder()
	s.AuditRecorder, s.ErrorRecorder = audit, failures
	s.AuditPipeline, s.ErrorPipeline = nil, nil
	webConf := rest.RestConf{Host: "127.0.0.1"}
	webConf.Middlewares.Log = false
	web := rest.MustNewServer(webConf)
	t.Cleanup(web.Stop)
	RegisterHandlers(web, s)
	const user, password = "fixture-private-user", "fixture-private-password"
	payload := `{"key":"hk","name":"HK","origin":"https://panel.example","enabled":true,"username":"` + user + `","password":"` + password + `"}`
	call := func(uid int64, body string) *httptest.ResponseRecorder {
		auth, err := s.JWTHandler.GenerateToken(jwt.TokenPayload{TenantID: tenant.DefaultTenantID, UserID: uid})
		require.NoError(t, err)
		req := httptest.NewRequest(http.MethodPost, vpnPanelPath+"/save?ignored="+password, strings.NewReader(body))
		req.Header.Set("Blade-Auth", "bearer "+auth.AccessToken)
		req.Header.Set("Blade-Tenant-Id", tenant.DefaultTenantID)
		req.Header.Set("Content-Type", "application/json")
		res := httptest.NewRecorder()
		web.ServeHTTP(res, req)
		require.NotContains(t, res.Body.String(), user)
		require.NotContains(t, res.Body.String(), password)
		return res
	}
	require.Equal(t, http.StatusForbidden, call(1, payload).Code)
	require.Nil(t, client.input)
	out := call(2, payload)
	require.Contains(t, out.Body.String(), `"id":"9007199254740993"`)
	require.Contains(t, out.Body.String(), `"maskedUsername":"******"`)
	require.Equal(t, "no-store", out.Header().Get("Cache-Control"))
	require.Equal(t, user, client.input.Username)
	require.True(t, client.input.Password == password)
	client.err = status.Error(codes.Unavailable, user+" "+password)
	call(2, payload)
	client.err = status.Error(codes.Internal, user+" "+password)
	call(2, payload)
	call(2, strings.TrimSuffix(payload, "}")+`,"unknown":"`+password+`"}`)
	entries, err := json.Marshal(audit.Entries())
	require.NoError(t, err)
	require.Contains(t, string(entries), "9007199254740993")
	require.NotContains(t, string(entries), user)
	require.NotContains(t, string(entries), password)
	diagnostics, err := json.Marshal(failures.Entries())
	require.NoError(t, err)
	require.NotEmpty(t, failures.Entries())
	require.NotContains(t, string(diagnostics), user)
	require.NotContains(t, string(diagnostics), password)
	require.NotEmpty(t, spans.Ended())
	for _, span := range spans.Ended() {
		fields := fmt.Sprint(span.Name(), span.Status().Description, span.Attributes(), span.Events())
		require.NotContains(t, fields, user)
		require.NotContains(t, fields, password)
	}
}

// TestVPNPanelListFiltersAndStatusCounts 验证面板列表网关透传 keyword/status 并输出全量 statusCounts。
func TestVPNPanelListFiltersAndStatusCounts(t *testing.T) {
	c := config.Config{Auth: config.AuthConfig{AccessSecret: "fixture-vpn-panel-list-secret-32"}}
	s := svc.NewServiceContext(c)
	t.Cleanup(s.Close)
	client := &panelManagementClient{}
	s.SystemClient, s.VPNClient = panelManagementSystem{}, client
	webConf := rest.RestConf{Host: "127.0.0.1"}
	webConf.Middlewares.Log = false
	web := rest.MustNewServer(webConf)
	t.Cleanup(web.Stop)
	RegisterHandlers(web, s)

	auth, err := s.JWTHandler.GenerateToken(jwt.TokenPayload{TenantID: tenant.DefaultTenantID, UserID: 2})
	require.NoError(t, err)
	req := httptest.NewRequest(http.MethodGet, vpnPanelPath+"/list?current=1&size=10&keyword=hk&status=connected", nil)
	req.Header.Set("Blade-Auth", "bearer "+auth.AccessToken)
	req.Header.Set("Blade-Tenant-Id", tenant.DefaultTenantID)
	res := httptest.NewRecorder()
	web.ServeHTTP(res, req)
	require.Equal(t, http.StatusOK, res.Code)
	require.Equal(t, "hk", client.listReq.GetKeyword())
	require.Equal(t, "connected", client.listReq.GetStatus())
	require.Contains(t, res.Body.String(), `"statusCounts":{"all":5,"connected":3,"alert":1,"disabled":1}`)
}
