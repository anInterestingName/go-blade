// Package handler 验证统一系统设置中心网关路由、权限裁剪、严格入参、错误码透传、公开站点配置与旧路由向后兼容。
package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/errorlog"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/ratelimit"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type settingsCenterSystemMock struct {
	systemv1.SystemServiceClient
	exactChecks int
}

func (m *settingsCenterSystemMock) GetUser(ctx context.Context, req *systemv1.GetUserRequest, _ ...grpc.CallOption) (*systemv1.GetUserResponse, error) {
	if !req.GetIdentityOnly() {
		m.exactChecks++
	}
	var perms []string
	switch req.GetUserId() {
	case 1:
		// 全量设置读写权限
		perms = []string{
			authv1.PermissionSettingsView, authv1.PermissionSettingsEdit,
			commercev1.PermissionSettingsView, commercev1.PermissionSettingsEdit,
			commercev1.PermissionPaymentSettingsView, commercev1.PermissionPaymentSettingsEdit,
			commercev1.PermissionPromoView, commercev1.PermissionPromoEdit,
			vpnv1.PermissionSettingsView, vpnv1.PermissionSettingsEdit,
			"system:settings:general:view", "system:settings:general:edit",
			"system:settings:legal:view", "system:settings:legal:edit",
			"system:settings:security:view", "system:settings:security:edit",
		}
	case 2:
		// 仅认证域读写权限（无 VPN/商城/支付/文档权限）
		perms = []string{authv1.PermissionSettingsView, authv1.PermissionSettingsEdit}
	case 3:
		// 仅通用设置只读（无编辑权、无开关权限）
		perms = []string{"system:settings:general:view"}
	case 4:
		// 仅支付设置读写权限
		perms = []string{commercev1.PermissionPaymentSettingsView, commercev1.PermissionPaymentSettingsEdit}
	case 5:
		// 无任何设置权限的普通用户
		perms = []string{"user:list"}
	}
	return &systemv1.GetUserResponse{
		User: &systemv1.UserInfo{
			Id:       req.GetUserId(),
			TenantId: tenant.FromTenant(ctx),
			Account:  "settings_tester",
			Name:     "设置测试员",
			Status:   1,
		},
		Permissions: perms,
		Roles:       []string{"settings_operator"},
	}, nil
}

func (m *settingsCenterSystemMock) GetUserRoutes(_ context.Context, _ *systemv1.GetUserRoutesRequest, _ ...grpc.CallOption) (*systemv1.GetUserRoutesResponse, error) {
	return &systemv1.GetUserRoutesResponse{Buttons: []string{}}, nil
}

type settingsCenterRPCMock struct {
	settingsv1.SettingsServiceClient
	listReq          *settingsv1.ListFeatureSettingsRequest
	listResp         *settingsv1.ListFeatureSettingsResponse
	listErr          error
	getManagedCalls  int
	updManagedCalls  int
	lastUpdKey       string
	lastUpdVal       bool
	lastUpdVer       int64
	lastUpdNoRetry   bool
	updManagedErr    error
	getDocReq        *settingsv1.GetSettingDocRequest
	getDocResp       *settingsv1.SettingDocRecord
	getDocErr        error
	updDocReq        *settingsv1.UpdateSettingDocRequest
	updDocNoRetry    bool
	updDocResp       *settingsv1.SettingDocRecord
	updDocErr        error
	publicReq        *settingsv1.GetPublicSiteConfigRequest
	publicCtxTenant  string
	publicResp       *settingsv1.PublicSiteConfig
	publicErr        error
	definitionsByKey map[string]settings.Definition
}

func (m *settingsCenterRPCMock) ListFeatureSettings(_ context.Context, req *settingsv1.ListFeatureSettingsRequest, _ ...grpc.CallOption) (*settingsv1.ListFeatureSettingsResponse, error) {
	m.listReq = req
	if m.listErr != nil {
		return nil, m.listErr
	}
	if m.listResp != nil {
		return m.listResp, nil
	}
	return &settingsv1.ListFeatureSettingsResponse{Items: []*settingsv1.FeatureSettingItem{}}, nil
}

func (m *settingsCenterRPCMock) GetManagedSetting(_ context.Context, req *settingsv1.GetManagedSettingRequest, _ ...grpc.CallOption) (*settingsv1.GetManagedSettingResponse, error) {
	m.getManagedCalls++
	def, ok := m.definitionsByKey[req.GetKey()]
	if !ok {
		return nil, status.Error(codes.PermissionDenied, "unknown key")
	}
	return &settingsv1.GetManagedSettingResponse{
		Record: &settingsv1.SettingRecord{
			Key:       def.Key,
			ValueType: settings.TypeBool,
			Source:    settings.SourceDefault,
			Version:   0,
			Value:     &settingsv1.SettingRecord_BoolValue{BoolValue: def.DefaultBool},
		},
	}, nil
}

func (m *settingsCenterRPCMock) UpdateManagedSetting(_ context.Context, req *settingsv1.UpdateManagedSettingRequest, opts ...grpc.CallOption) (*settingsv1.UpdateManagedSettingResponse, error) {
	m.updManagedCalls++
	m.lastUpdKey = req.GetKey()
	m.lastUpdVal = req.GetBoolValue()
	m.lastUpdVer = req.GetExpectedVersion()
	m.lastUpdNoRetry = hasWithoutRetryCallOpt(opts)
	if m.updManagedErr != nil {
		return nil, m.updManagedErr
	}
	return &settingsv1.UpdateManagedSettingResponse{
		Record: &settingsv1.SettingRecord{
			Key:       req.GetKey(),
			ValueType: settings.TypeBool,
			Source:    settings.SourceExplicit,
			Version:   req.GetExpectedVersion() + 1,
			Value:     &settingsv1.SettingRecord_BoolValue{BoolValue: req.GetBoolValue()},
			UpdatedAt: "2026-12-09T09:00:00Z",
			UpdatedBy: 9007199254740999,
		},
	}, nil
}

func (m *settingsCenterRPCMock) GetSettingDoc(_ context.Context, req *settingsv1.GetSettingDocRequest, _ ...grpc.CallOption) (*settingsv1.SettingDocRecord, error) {
	m.getDocReq = req
	if m.getDocErr != nil {
		return nil, m.getDocErr
	}
	return m.getDocResp, nil
}

func (m *settingsCenterRPCMock) UpdateSettingDoc(_ context.Context, req *settingsv1.UpdateSettingDocRequest, opts ...grpc.CallOption) (*settingsv1.SettingDocRecord, error) {
	m.updDocReq = req
	m.updDocNoRetry = hasWithoutRetryCallOpt(opts)
	if m.updDocErr != nil {
		return nil, m.updDocErr
	}
	return m.updDocResp, nil
}

func (m *settingsCenterRPCMock) GetPublicSiteConfig(ctx context.Context, req *settingsv1.GetPublicSiteConfigRequest, _ ...grpc.CallOption) (*settingsv1.PublicSiteConfig, error) {
	m.publicReq = req
	m.publicCtxTenant = tenant.FromTenant(ctx)
	if m.publicErr != nil {
		return nil, m.publicErr
	}
	return m.publicResp, nil
}

type settingsCenterAuthMock struct {
	authv1.AuthServiceClient
	emailResp    *authv1.EmailConfigResponse
	registerResp *authv1.GetRegisterConfigResponse
	sessionResp  *authv1.BrowserSessionConfigResponse
}

func (m *settingsCenterAuthMock) GetEmailLoginConfig(_ context.Context, _ *authv1.EmailConfigRequest, _ ...grpc.CallOption) (*authv1.EmailConfigResponse, error) {
	return m.emailResp, nil
}

func (m *settingsCenterAuthMock) GetRegisterConfig(_ context.Context, _ *authv1.GetRegisterConfigRequest, _ ...grpc.CallOption) (*authv1.GetRegisterConfigResponse, error) {
	return m.registerResp, nil
}

func (m *settingsCenterAuthMock) GetBrowserSessionConfig(_ context.Context, _ *authv1.BrowserSessionConfigRequest, _ ...grpc.CallOption) (*authv1.BrowserSessionConfigResponse, error) {
	return m.sessionResp, nil
}

func hasWithoutRetryCallOpt(opts []grpc.CallOption) bool {
	target := rpc.WithoutRetry()
	for _, opt := range opts {
		if opt == target {
			return true
		}
	}
	return false
}

func newSettingsCenterTestGateway(t *testing.T, limiter *ratelimit.Limiter) (*svc.ServiceContext, *rest.Server, *settingsCenterSystemMock, *settingsCenterRPCMock, *settingsCenterAuthMock, *auditlog.MemoryRecorder) {
	t.Helper()
	cfg := config.Config{
		Auth:               config.AuthConfig{AccessSecret: "fixture-settings-center-secret-32b"},
		CORSAllowedOrigins: []string{"https://console.example.test"},
		BrowserSession: config.BrowserSessionConfig{
			Enabled:    true,
			CSRFSecret: "0123456789abcdef0123456789abcdef",
		},
	}
	s := svc.NewServiceContext(cfg)
	t.Cleanup(s.Close)

	defs := make(map[string]settings.Definition)
	for _, d := range allFeatureSettingDefinitions() {
		defs[d.Key] = d
	}

	sysMock := &settingsCenterSystemMock{}
	rpcMock := &settingsCenterRPCMock{definitionsByKey: defs}
	authMock := &settingsCenterAuthMock{
		emailResp:    &authv1.EmailConfigResponse{Enabled: true, PasswordEmailRequired: false, PasswordResetEnabled: true},
		registerResp: &authv1.GetRegisterConfigResponse{Enabled: true, DefaultTenantId: "100001", CaptchaEnabled: true, AccountMinLength: 4, AccountMaxLength: 32, PasswordMinLength: 10, PasswordMaxLength: 64},
		sessionResp:  &authv1.BrowserSessionConfigResponse{Enabled: true, RememberedSeconds: 7 * 86400, OrdinarySeconds: 43200, AccessSeconds: 900},
	}
	auditMem := auditlog.NewMemoryRecorder()
	s.SystemClient = sysMock
	s.SettingsClient = rpcMock
	s.AuthClient = authMock
	s.RateLimiter = limiter
	s.AuditRecorder = auditMem
	s.ErrorRecorder = errorlog.NewMemoryRecorder()
	s.AuditPipeline, s.ErrorPipeline = nil, nil

	webConf := rest.RestConf{Host: "127.0.0.1"}
	webConf.Middlewares.Log = false
	web := rest.MustNewServer(webConf)
	t.Cleanup(web.Stop)
	RegisterHandlers(web, s)
	return s, web, sysMock, rpcMock, authMock, auditMem
}

func settingsCenterCall(t *testing.T, s *svc.ServiceContext, web *rest.Server, method, target, body string, userID int64, tokenTenant, headerTenant string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	if userID > 0 {
		tok, err := s.JWTHandler.GenerateToken(jwt.TokenPayload{TenantID: tokenTenant, UserID: userID})
		require.NoError(t, err)
		req.Header.Set("Blade-Auth", "bearer "+tok.AccessToken)
	}
	if headerTenant != "" {
		req.Header.Set(tenant.HeaderTenantID, headerTenant)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	w := httptest.NewRecorder()
	web.ServeHTTP(w, req)
	return w
}

// TestSettingsCenter_FeaturesRoutesAndLegacyCompatibility 验证统一功能开关、认证域分域路由、严格入参、权限隔离、48302 与旧路由兼容。
func TestSettingsCenter_FeaturesRoutesAndLegacyCompatibility(t *testing.T) {
	s, web, _, rpcMock, _, auditMem := newSettingsCenterTestGateway(t, nil)

	// 1. 未认证全部拒绝 401
	for _, ep := range []struct{ method, path string }{
		{http.MethodGet, "/blade-settings/features"},
		{http.MethodPost, "/blade-settings/features/item"},
		{http.MethodGet, "/blade-auth/settings/list"},
		{http.MethodPost, "/blade-auth/settings/item"},
		{http.MethodGet, "/blade-settings/doc/general"},
		{http.MethodPost, "/blade-settings/doc/general"},
	} {
		w := settingsCenterCall(t, s, web, ep.method, ep.path, "", 0, "", "")
		require.Equal(t, http.StatusUnauthorized, w.Code, "%s %s", ep.method, ep.path)
	}

	// 2. GET /blade-settings/features 透传 mode 与 domain、输出 camelCase 与 no-store
	rpcMock.listResp = &settingsv1.ListFeatureSettingsResponse{
		Items: []*settingsv1.FeatureSettingItem{
			{
				Key:                authv1.KeyRegisterEnabled,
				Domain:             "auth",
				DisplayName:        "开放自助注册",
				Description:        "允许访客自主注册账号",
				Enabled:            false,
				Source:             "default",
				Version:            0,
				CacheMaxAgeSeconds: 30,
				HighRiskClose:      true,
				CanEdit:            true,
			},
		},
	}
	wList := settingsCenterCall(t, s, web, http.MethodGet, "/blade-settings/features?mode=authoritative&domain=auth", "", 2, "100001", "100001")
	require.Equal(t, http.StatusOK, wList.Code)
	require.Equal(t, "no-store", wList.Header().Get("Cache-Control"))
	envList := decodeEnvelope(t, wList)
	require.True(t, envList.Success, envList.Msg)
	require.Equal(t, "authoritative", rpcMock.listReq.GetMode())
	require.Equal(t, "auth", rpcMock.listReq.GetDomain())
	require.Contains(t, string(envList.Data), `"displayName":"开放自助注册"`)
	require.Contains(t, string(envList.Data), `"canEdit":true`)

	// 3. POST /blade-settings/features/item 严格入参校验（未知字段、字符串布尔、负数版本、尾随 JSON、未知键）
	for _, badBody := range []string{
		`{"key":"auth.register.enabled","enabled":true,"expectedVersion":0,"extra":1}`,
		`{"key":"auth.register.enabled","enabled":"true","expectedVersion":0}`,
		`{"key":"auth.register.enabled","enabled":true,"expectedVersion":-1}`,
		`{"key":"auth.register.enabled","enabled":null,"expectedVersion":0}`,
		`{"key":"auth.register.enabled","enabled":true,"expectedVersion":0}{"x":1}`,
		`{"key":"unknown.feature.flag","enabled":true,"expectedVersion":0}`,
	} {
		w := settingsCenterCall(t, s, web, http.MethodPost, "/blade-settings/features/item", badBody, 1, "100001", "100001")
		require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
		require.Equal(t, xerr.RequestParamError, decodeEnvelope(t, w).Code, badBody)
	}
	require.Zero(t, rpcMock.updManagedCalls)

	// 4. 权限隔离：仅持 auth:settings:edit 的用户(2) 修改 vpn / 支付开关必须被 403 拦截且不触发下游 RPC；无权用户(5) 拦截 403
	wNoPerm := settingsCenterCall(t, s, web, http.MethodPost, "/blade-settings/features/item", `{"key":"auth.register.enabled","enabled":true,"expectedVersion":0}`, 5, "100001", "100001")
	require.Equal(t, http.StatusForbidden, wNoPerm.Code)
	wCrossDomain := settingsCenterCall(t, s, web, http.MethodPost, "/blade-settings/features/item", `{"key":"vpn.subscription.operator_grant_enabled","enabled":false,"expectedVersion":0}`, 2, "100001", "100001")
	require.Equal(t, http.StatusForbidden, wCrossDomain.Code)
	wCrossPayment := settingsCenterCall(t, s, web, http.MethodPost, "/blade-settings/features/item", `{"key":"commerce.payment.recharge_enabled","enabled":false,"expectedVersion":0}`, 2, "100001", "100001")
	require.Equal(t, http.StatusForbidden, wCrossPayment.Code)
	require.Zero(t, rpcMock.updManagedCalls)

	// 5. 合法更新 auth.register.enabled：无重试、no-store、omit_audit_payload、返回扩展字段
	wAuthUpd := settingsCenterCall(t, s, web, http.MethodPost, "/blade-settings/features/item", `{"key":"auth.register.enabled","enabled":true,"expectedVersion":0}`, 2, "100001", "100001")
	require.Equal(t, http.StatusOK, wAuthUpd.Code)
	require.Equal(t, "no-store", wAuthUpd.Header().Get("Cache-Control"))
	envAuthUpd := decodeEnvelope(t, wAuthUpd)
	require.True(t, envAuthUpd.Success, envAuthUpd.Msg)
	require.True(t, rpcMock.lastUpdNoRetry, "开关更新必须禁用 gRPC 自动重试")
	var updView featureSettingUpdateView
	require.NoError(t, json.Unmarshal(envAuthUpd.Data, &updView))
	require.Equal(t, authv1.KeyRegisterEnabled, updView.Key)
	require.Equal(t, "auth", updView.Domain)
	require.True(t, updView.HighRiskClose)
	require.True(t, updView.CanEdit)
	require.Equal(t, int32(30), updView.CacheMaxAgeSeconds)
	require.Equal(t, int64(1), updView.Version)

	// 审计日志遵守 omit_audit_payload，不落盘请求载荷
	auditEntries := auditMem.Entries()
	require.NotEmpty(t, auditEntries)
	require.Equal(t, `{"result_code":200}`, auditEntries[len(auditEntries)-1].RequestBody)
	require.NotContains(t, auditEntries[len(auditEntries)-1].RequestBody, authv1.KeyRegisterEnabled)

	// 6. 校验 AC-011 四项高危关闭开关与非高危开关标志严格对齐 System 权威定义
	wPayUpd := settingsCenterCall(t, s, web, http.MethodPost, "/blade-settings/features/item", `{"key":"commerce.payment.recharge_enabled","enabled":false,"expectedVersion":1}`, 4, "100001", "100001")
	require.Equal(t, http.StatusOK, wPayUpd.Code)
	var payView featureSettingUpdateView
	require.NoError(t, json.Unmarshal(decodeEnvelope(t, wPayUpd).Data, &payView))
	require.Equal(t, "commerce", payView.Domain)
	require.True(t, payView.HighRiskClose)
	require.Equal(t, int32(0), payView.CacheMaxAgeSeconds)

	for _, tc := range []struct {
		key        string
		wantDomain string
		wantHigh   bool
		wantMaxAge int32
	}{
		{commercev1.PaymentDirectPayEnabled.Key, "commerce", true, 0},
		{vpnv1.KeyCommerceFulfillmentEnabled, "vpn", true, 30},
		{authv1.KeyPasswordResetEnabled, "auth", false, 30},
		{vpnv1.KeyOperatorGrantEnabled, "vpn", false, 30},
		{commercev1.FulfillmentVPNSalesEnabled.Key, "commerce", false, 30},
	} {
		wItem := settingsCenterCall(t, s, web, http.MethodPost, "/blade-settings/features/item",
			`{"key":"`+tc.key+`","enabled":false,"expectedVersion":0}`, 1, "100001", "100001")
		require.Equal(t, http.StatusOK, wItem.Code, tc.key)
		var view featureSettingUpdateView
		require.NoError(t, json.Unmarshal(decodeEnvelope(t, wItem).Data, &view), tc.key)
		require.Equal(t, tc.wantDomain, view.Domain, tc.key)
		require.Equal(t, tc.wantHigh, view.HighRiskClose, tc.key)
		require.Equal(t, tc.wantMaxAge, view.CacheMaxAgeSeconds, tc.key)
	}

	// 7. 乐观锁冲突透传 48302
	rpcMock.updManagedErr = xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsConflict, "version conflict"))
	wConflict := settingsCenterCall(t, s, web, http.MethodPost, "/blade-settings/features/item", `{"key":"auth.register.enabled","enabled":false,"expectedVersion":0}`, 2, "100001", "100001")
	require.Equal(t, xerr.SettingsConflict, decodeEnvelope(t, wConflict).Code)
	rpcMock.updManagedErr = nil

	// 8. 认证域分域路由 /blade-auth/settings/list & /item 与旧分域路由保持兼容
	wAuthList := settingsCenterCall(t, s, web, http.MethodGet, "/blade-auth/settings/list?mode=cached", "", 2, "100001", "100001")
	require.Equal(t, http.StatusOK, wAuthList.Code)
	require.Equal(t, "no-store", wAuthList.Header().Get("Cache-Control"))
	var authRows []runtimeSettingView
	require.NoError(t, json.Unmarshal(decodeEnvelope(t, wAuthList).Data, &authRows))
	require.Len(t, authRows, 3)

	wAuthItem := settingsCenterCall(t, s, web, http.MethodPost, "/blade-auth/settings/item", `{"key":"auth.password_reset.enabled","enabled":false,"expectedVersion":0}`, 2, "100001", "100001")
	require.True(t, decodeEnvelope(t, wAuthItem).Success)
	// /blade-auth/settings/item 拒绝非 auth 键
	wAuthWrongKey := settingsCenterCall(t, s, web, http.MethodPost, "/blade-auth/settings/item", `{"key":"vpn.subscription.operator_grant_enabled","enabled":false,"expectedVersion":0}`, 2, "100001", "100001")
	require.Equal(t, xerr.RequestParamError, decodeEnvelope(t, wAuthWrongKey).Code)

	// 旧路由向后兼容验证
	for _, legacyPath := range []string{
		"/blade-vpn/settings/list",
		"/blade-vpn/settings/operator-grant",
		"/blade-commerce/settings/list",
		"/blade-commerce/promo/settings/list",
	} {
		wLegacy := settingsCenterCall(t, s, web, http.MethodGet, legacyPath, "", 1, "100001", "100001")
		require.Equal(t, http.StatusOK, wLegacy.Code, legacyPath)
		require.Equal(t, "no-store", wLegacy.Header().Get("Cache-Control"), legacyPath)
		require.True(t, decodeEnvelope(t, wLegacy).Success, legacyPath)
	}
}

// TestSettingsCenter_SettingDocsAndErrorPassthrough 验证结构化设置文档路由的权限、严格 JSON、no-store、无重试、审计脱敏及 48307/48308/48309 透传。
func TestSettingsCenter_SettingDocsAndErrorPassthrough(t *testing.T) {
	s, web, _, rpcMock, _, auditMem := newSettingsCenterTestGateway(t, nil)

	// 1. 路径归一化防高基数指标爆炸
	require.Equal(t, "/blade-settings/doc/:group", metrics.NormalizePath("/blade-settings/doc/general"))
	require.Equal(t, "/blade-settings/doc/:group", metrics.NormalizePath("/blade-settings/doc/random-attacker-probe-999"))

	// 2. 无权用户(5) 读/写文档被 403 拦截，只读用户(3) 写文档被 403 拦截，且均不调用下游 RPC
	require.Equal(t, http.StatusForbidden, settingsCenterCall(t, s, web, http.MethodGet, "/blade-settings/doc/general", "", 5, "100001", "100001").Code)
	require.Equal(t, http.StatusForbidden, settingsCenterCall(t, s, web, http.MethodPost, "/blade-settings/doc/general", `{"expectedVersion":0,"general":{"siteName":"Acme"}}`, 3, "100001", "100001").Code)
	require.Nil(t, rpcMock.getDocReq)
	require.Nil(t, rpcMock.updDocReq)

	// 3. 合法 GET /blade-settings/doc/general?mode=authoritative
	rpcMock.getDocResp = &settingsv1.SettingDocRecord{
		Group:              "general",
		Source:             "tenant",
		Version:            2,
		UpdatedAt:          "2026-12-09T09:00:00Z",
		UpdatedBy:          9007199254740999,
		CacheMaxAgeSeconds: 30,
		Payload: &settingsv1.SettingDocRecord_General{
			General: &settingsv1.GeneralSettingDoc{
				SiteName: "Acme Portal",
				Appearance: &settingsv1.AppearanceDefaults{
					Theme: "dark", ColorPrimary: "#4f46e5", SidebarTheme: "dark", Layout: "side", ContentWidth: "fluid",
				},
			},
		},
	}
	wGet := settingsCenterCall(t, s, web, http.MethodGet, "/blade-settings/doc/general?mode=authoritative", "", 3, "100001", "100001")
	require.Equal(t, http.StatusOK, wGet.Code)
	require.Equal(t, "no-store", wGet.Header().Get("Cache-Control"))
	envGet := decodeEnvelope(t, wGet)
	require.True(t, envGet.Success, envGet.Msg)
	require.Equal(t, "general", rpcMock.getDocReq.GetGroup())
	require.Equal(t, "authoritative", rpcMock.getDocReq.GetMode())
	require.Contains(t, string(envGet.Data), `"siteName":"Acme Portal"`)
	require.Contains(t, string(envGet.Data), `"updatedBy":"9007199254740999"`)

	// 4. POST /blade-settings/doc/general：严格 JSON 拦截未知字段、缺少 expectedVersion 与互斥 oneof
	for _, badBody := range []string{
		`{"general":{"siteName":"Acme"}}`,
		`{"expectedVersion":0,"general":{"siteName":"Acme","unknownField":1}}`,
		`{"expectedVersion":0,"general":{"siteName":"Acme"},"legal":{"showLinks":true}}`,
	} {
		wBad := settingsCenterCall(t, s, web, http.MethodPost, "/blade-settings/doc/general", badBody, 1, "100001", "100001")
		require.Equal(t, "no-store", wBad.Header().Get("Cache-Control"))
		require.Equal(t, xerr.RequestParamError, decodeEnvelope(t, wBad).Code, badBody)
	}
	require.Nil(t, rpcMock.updDocReq)

	// 5. 首次保存 expectedVersion=0 通过 JSON_STRICT required 校验，禁用自动重试，且审计不落盘正文
	rpcMock.updDocResp = &settingsv1.SettingDocRecord{
		Group: "legal", Source: "tenant", Version: 1, CacheMaxAgeSeconds: 30,
		Payload: &settingsv1.SettingDocRecord_Legal{
			Legal: &settingsv1.LegalSettingDoc{
				ShowLinks: true,
				Terms:     &settingsv1.LegalDocumentItem{Mode: "markdown", Title: "服务协议", Version: "v1.0", Content: "SECRET_LONG_TERMS_TEXT"},
				Privacy:   &settingsv1.LegalDocumentItem{Mode: "markdown", Title: "隐私政策", Version: "v1.0", Content: "privacy"},
			},
		},
	}
	legalBody := `{"expectedVersion":0,"legal":{"showLinks":true,"requireCheckboxOnRegister":true,"showLoginImplicitNotice":true,"terms":{"mode":"markdown","title":"服务协议","version":"v1.0","url":"","content":"SECRET_LONG_TERMS_TEXT"},"privacy":{"mode":"markdown","title":"隐私政策","version":"v1.0","url":"","content":"privacy"}}}`
	wSave := settingsCenterCall(t, s, web, http.MethodPost, "/blade-settings/doc/legal", legalBody, 1, "100001", "100001")
	require.Equal(t, http.StatusOK, wSave.Code)
	require.Equal(t, "no-store", wSave.Header().Get("Cache-Control"))
	require.True(t, decodeEnvelope(t, wSave).Success)
	require.Equal(t, "legal", rpcMock.updDocReq.GetGroup())
	require.Equal(t, int64(0), rpcMock.updDocReq.GetExpectedVersion())
	require.True(t, rpcMock.updDocNoRetry, "设置文档更新必须禁用 gRPC 自动重试")
	entries := auditMem.Entries()
	require.NotEmpty(t, entries)
	require.Equal(t, `{"object_id":"legal","result_code":200}`, entries[len(entries)-1].RequestBody)
	require.NotContains(t, entries[len(entries)-1].RequestBody, "SECRET_LONG_TERMS_TEXT")

	// 6. 透传业务错误码 48307 / 48308 / 48309
	for _, code := range []int{xerr.SettingDocNotFound, xerr.SettingDocInvalid, xerr.SettingDocConflict} {
		rpcMock.updDocErr = xerr.ToGrpcError(xerr.NewCodeError(code, xerr.MapErrMsg(code)))
		wErr := settingsCenterCall(t, s, web, http.MethodPost, "/blade-settings/doc/auth_security",
			`{"expectedVersion":1,"authSecurity":{"maxLoginAttempts":5,"lockDurationMinutes":15,"passwordMinLength":8}}`, 1, "100001", "100001")
		require.Equal(t, code, decodeEnvelope(t, wErr).Code)
	}
	rpcMock.updDocErr = nil
}

// TestSettingsCenter_PublicSiteConfigAndAuthConfigVO 验证公开站点配置匿名放行、租户解析、限流、脱敏、安全降级与认证公开配置 VO 字段对齐。
func TestSettingsCenter_PublicSiteConfigAndAuthConfigVO(t *testing.T) {
	limiter := ratelimit.NewLimiter(ratelimit.Config{Rate: 100, Window: time.Minute})
	s, web, _, rpcMock, _, _ := newSettingsCenterTestGateway(t, limiter)

	rpcMock.publicResp = &settingsv1.PublicSiteConfig{
		TenantId:      "100001",
		SiteName:      "Acme Cloud",
		LoginHeadline: "欢迎登录",
		LoginSubtitle: "多租户控制台",
		LogoUrl:       "https://cdn.example.com/logo.png",
		SupportEmail:  "support@example.com",
		Copyright:     "© 2026 Acme",
		IcpNumber:     "京ICP备20260001号",
		IcpUrl:        "https://beian.miit.gov.cn/",
		Appearance: &settingsv1.AppearanceDefaults{
			Theme: "system", ColorPrimary: "#2563eb", SidebarTheme: "auto", Layout: "mix", ContentWidth: "fixed", Collapse: true,
		},
		Legal: &settingsv1.LegalSettingDoc{
			ShowLinks: true, RequireCheckboxOnRegister: true, ShowLoginImplicitNotice: true,
			Terms:   &settingsv1.LegalDocumentItem{Mode: "markdown", Title: "服务协议", Version: "v1.0", Content: "# Terms"},
			Privacy: &settingsv1.LegalDocumentItem{Mode: "url", Title: "隐私政策", Version: "v1.0", Url: "https://example.com/privacy"},
		},
		DocVersions: &settingsv1.PublicSiteDocVersions{General: 3, Legal: 2},
	}

	// 1. 匿名访问 ?tenantId=100001 成功返回公开白名单与 no-store，不暴露内部安全/审计字段
	wPub := settingsCenterCall(t, s, web, http.MethodGet, "/blade-system/public/site-config?tenantId=100001", "", 0, "", "")
	require.Equal(t, http.StatusOK, wPub.Code)
	require.Equal(t, "no-store", wPub.Header().Get("Cache-Control"))
	envPub := decodeEnvelope(t, wPub)
	require.True(t, envPub.Success, envPub.Msg)
	require.Equal(t, "100001", rpcMock.publicReq.GetTenantId())
	var pubMap map[string]any
	require.NoError(t, json.Unmarshal(envPub.Data, &pubMap))
	require.Equal(t, "Acme Cloud", pubMap["siteName"])
	for _, forbidden := range []string{"authSecurity", "maxLoginAttempts", "lockDurationMinutes", "updatedBy", "audit"} {
		require.NotContains(t, pubMap, forbidden)
	}

	// 2. 支持 tenant_id 别名与 Blade-Tenant-Id 请求头租户解析
	wAlias := settingsCenterCall(t, s, web, http.MethodGet, "/blade-system/public/site-config?tenant_id=100002", "", 0, "", "")
	require.True(t, decodeEnvelope(t, wAlias).Success)
	require.Equal(t, "100002", rpcMock.publicReq.GetTenantId())

	wHeader := settingsCenterCall(t, s, web, http.MethodGet, "/blade-system/public/site-config", "", 0, "", "100003")
	require.True(t, decodeEnvelope(t, wHeader).Success)
	require.Equal(t, "100003", rpcMock.publicCtxTenant)

	// 3. 上游异常与客户端缺失时返回安全降级错误，绝不泄露内部 DSN/堆栈细节
	rpcMock.publicErr = status.Error(codes.Internal, "postgres password=super_secret_dsn_leak connection refused")
	wErr := settingsCenterCall(t, s, web, http.MethodGet, "/blade-system/public/site-config", "", 0, "", "")
	envErr := decodeEnvelope(t, wErr)
	require.False(t, envErr.Success)
	require.NotContains(t, wErr.Body.String(), "super_secret_dsn_leak")
	rpcMock.publicErr = nil

	origClient := s.SettingsClient
	s.SettingsClient = nil
	wNil := settingsCenterCall(t, s, web, http.MethodGet, "/blade-system/public/site-config", "", 0, "", "")
	require.Equal(t, http.StatusServiceUnavailable, wNil.Code)
	s.SettingsClient = origClient

	// 4. 验证公开端点保留限流保护
	tightLimiter := ratelimit.NewLimiter(ratelimit.Config{Rate: 1, Window: time.Minute})
	sTight, webTight, _, rpcTight, _, _ := newSettingsCenterTestGateway(t, tightLimiter)
	rpcTight.publicResp = rpcMock.publicResp
	req1 := httptest.NewRequest(http.MethodGet, "/blade-system/public/site-config", nil)
	req1.RemoteAddr = "198.51.100.20:1234"
	w1 := httptest.NewRecorder()
	webTight.ServeHTTP(w1, req1)
	require.Equal(t, http.StatusOK, w1.Code)
	req2 := httptest.NewRequest(http.MethodGet, "/blade-system/public/site-config", nil)
	req2.RemoteAddr = "198.51.100.20:1234"
	w2 := httptest.NewRecorder()
	webTight.ServeHTTP(w2, req2)
	require.Equal(t, http.StatusTooManyRequests, w2.Code)
	_ = sTight

	// 5. 验证 Auth 三个匿名公开配置 VO 字段与前端 FE-02 对齐（含 passwordResetEnabled 与 passwordMinLength）
	wEmail := settingsCenterCall(t, s, web, http.MethodGet, "/blade-auth/email/config", "", 0, "", "")
	require.Equal(t, http.StatusOK, wEmail.Code)
	envEmail := decodeEnvelope(t, wEmail)
	require.True(t, envEmail.Success)
	require.Contains(t, string(envEmail.Data), `"passwordResetEnabled":true`)

	wReg := settingsCenterCall(t, s, web, http.MethodGet, "/blade-auth/register/config?tenantId=100001", "", 0, "", "")
	require.Equal(t, http.StatusOK, wReg.Code)
	envReg := decodeEnvelope(t, wReg)
	require.True(t, envReg.Success)
	require.Contains(t, string(envReg.Data), `"passwordMinLength":10`)

	wSess := settingsCenterCall(t, s, web, http.MethodGet, "/blade-auth/session/config", "", 0, "", "")
	require.Equal(t, http.StatusOK, wSess.Code)
	require.Equal(t, "no-store", wSess.Header().Get("Cache-Control"))
	envSess := decodeEnvelope(t, wSess)
	require.True(t, envSess.Success)
	require.Contains(t, string(envSess.Data), `"enabled":true`)
}

// TestAuthWrite_ServiceUnavailablePreserves503AndLocalizedMsg 验证 Auth 写路径返回结构化 503 错误时，网关透传 HTTP/JSON 503 与本地化提示而不降级为 500。
func TestAuthWrite_ServiceUnavailablePreserves503AndLocalizedMsg(t *testing.T) {
	s, web, _, _, _, _ := newSettingsCenterTestGateway(t, nil)
	s.AuthClient = &authServiceUnavailableMock{}

	wReg := settingsCenterCall(t, s, web, http.MethodPost, "/blade-auth/register",
		`{"tenantId":"100001","email":"guest@example.test","password":"Password1234","confirmPassword":"Password1234","captchaKey":"k","captchaCode":"1234"}`,
		0, "", "100001")
	envReg := decodeEnvelope(t, wReg)
	require.Equal(t, http.StatusOK, wReg.Code)
	require.Equal(t, xerr.ServiceUnavailable, envReg.Code)
	require.Contains(t, envReg.Msg, "注册配置服务暂不可用")
}

type authServiceUnavailableMock struct {
	authv1.AuthServiceClient
}

func (m *authServiceUnavailableMock) Register(ctx context.Context, _ *authv1.RegisterRequest, _ ...grpc.CallOption) (*authv1.RegisterResponse, error) {
	return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.ServiceUnavailable, "注册配置服务暂不可用，请稍后重试"))
}
