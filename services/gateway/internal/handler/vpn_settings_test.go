package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/errorlog"
	"github.com/go-blade/pkg/jwt"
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

type settingsSystemMock struct {
	systemv1.SystemServiceClient
	exactChecks int
}

// GetUser 根据测试用户 ID 返回精确权限或冻结账号状态，并断言设置接口使用实时精确权限查询。
func (m *settingsSystemMock) GetUser(ctx context.Context, req *systemv1.GetUserRequest, _ ...grpc.CallOption) (*systemv1.GetUserResponse, error) {
	if !req.GetIdentityOnly() {
		m.exactChecks++
	}
	userStatus := int32(1)
	var perms []string
	switch req.GetUserId() {
	case 1:
		perms = []string{vpnv1.PermissionSettingsView, vpnv1.PermissionSettingsEdit, vpnv1.PermissionSubscriptionGrant, commercev1.PermissionSettingsView, commercev1.PermissionSettingsEdit}
	case 2:
		perms = []string{vpnv1.PermissionSettingsView}
	case 3:
		perms = []string{vpnv1.PermissionSettingsEdit}
	case 4:
		userStatus = 2
	case 5:
		perms = []string{vpnv1.PermissionSubscriptionGrant}
	}
	return &systemv1.GetUserResponse{
		User: &systemv1.UserInfo{
			Id:       req.GetUserId(),
			TenantId: tenant.FromTenant(ctx),
			Status:   userStatus,
		},
		Permissions: perms,
		Roles:       []string{"administrator"},
	}, nil
}

type settingsRPCMock struct {
	settingsv1.SettingsServiceClient
	getCalls    int
	updateCalls int
	lastMode    settings.ReadMode
	lastValue   bool
	lastVer     int64
	getResp     *settingsv1.SettingRecord
	definitions map[string]settings.Definition
	getErr      error
	updateResp  *settingsv1.SettingRecord
	updateErr   error
}

// GetManagedSetting 记录读取模式并返回预置受管配置或模拟异常。
func (m *settingsRPCMock) GetManagedSetting(_ context.Context, req *settingsv1.GetManagedSettingRequest, _ ...grpc.CallOption) (*settingsv1.GetManagedSettingResponse, error) {
	m.getCalls++
	m.lastMode = req.GetReadMode()
	if m.getErr != nil {
		return nil, m.getErr
	}
	if def, ok := m.definitions[req.GetKey()]; ok {
		return &settingsv1.GetManagedSettingResponse{Record: &settingsv1.SettingRecord{
			Key: def.Key, ValueType: def.Type, Source: settings.SourceDefault,
			Value: &settingsv1.SettingRecord_BoolValue{BoolValue: def.DefaultBool},
		}}, nil
	}
	return &settingsv1.GetManagedSettingResponse{Record: m.getResp}, nil
}

// UpdateManagedSetting 记录期望版本号并返回更新结果或并发/不可用错误。
func (m *settingsRPCMock) UpdateManagedSetting(_ context.Context, req *settingsv1.UpdateManagedSettingRequest, _ ...grpc.CallOption) (*settingsv1.UpdateManagedSettingResponse, error) {
	m.updateCalls++
	m.lastValue = req.GetBoolValue()
	m.lastVer = req.GetExpectedVersion()
	if m.updateErr != nil {
		return nil, m.updateErr
	}
	return &settingsv1.UpdateManagedSettingResponse{Record: m.updateResp}, nil
}

type disabledGrantVPNMock struct {
	vpnv1.VPNServiceClient
}

// GrantSubscription 模拟新运营发放被租户开关拒绝并返回业务错误码 48304。
func (disabledGrantVPNMock) GrantSubscription(context.Context, *vpnv1.GrantSubscriptionRequest, ...grpc.CallOption) (*vpnv1.SubscriptionView, error) {
	return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.VPNOperatorGrantDisabled, xerr.MapErrMsg(xerr.VPNOperatorGrantDisabled)))
}

type gatewayJSONEnvelope struct {
	Code    int             `json:"code"`
	Success bool            `json:"success"`
	Msg     string          `json:"msg"`
	Data    json.RawMessage `json:"data"`
}

func decodeEnvelope(t *testing.T, w *httptest.ResponseRecorder) gatewayJSONEnvelope {
	t.Helper()
	var env gatewayJSONEnvelope
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &env), w.Body.String())
	return env
}

// TestVPNSettingsRoutes_PermissionsValidationErrorMappingAndIsolation 验证网关设置接口权限隔离、严格校验、错误码与发放拒绝透传。
func TestVPNSettingsRoutes_PermissionsValidationErrorMappingAndIsolation(t *testing.T) {
	s := svc.NewServiceContext(config.Config{Auth: config.AuthConfig{AccessSecret: "fixture-vpn-settings-secret-32chars"}})
	t.Cleanup(s.Close)

	sysMock := &settingsSystemMock{}
	rpcMock := &settingsRPCMock{
		getResp: &settingsv1.SettingRecord{
			Key:       vpnv1.KeyOperatorGrantEnabled,
			ValueType: settings.TypeBool,
			Source:    settings.SourceDefault,
			Version:   0,
			Value:     &settingsv1.SettingRecord_BoolValue{BoolValue: true},
		},
		updateResp: &settingsv1.SettingRecord{
			Key:       vpnv1.KeyOperatorGrantEnabled,
			ValueType: settings.TypeBool,
			Source:    settings.SourceExplicit,
			Version:   1,
			Value:     &settingsv1.SettingRecord_BoolValue{BoolValue: false},
			UpdatedAt: "2026-11-23T12:00:00Z",
			UpdatedBy: 9007199254740999,
		},
	}
	// 故意将 VPNClient 保持为 nil，验证止损设置接口不依赖 VPN 服务存活。
	s.SystemClient = sysMock
	s.SettingsClient = rpcMock
	s.AuditRecorder = auditlog.NewMemoryRecorder()
	s.ErrorRecorder = errorlog.NewMemoryRecorder()
	s.AuditPipeline, s.ErrorPipeline = nil, nil

	webConf := rest.RestConf{Host: "127.0.0.1"}
	webConf.Middlewares.Log = false
	web := rest.MustNewServer(webConf)
	t.Cleanup(web.Stop)
	RegisterHandlers(web, s)

	call := func(method, target, body string, userID int64, tokenTenant, headerTenant string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, target, strings.NewReader(body))
		if userID > 0 {
			token, err := s.JWTHandler.GenerateToken(jwt.TokenPayload{TenantID: tokenTenant, UserID: userID})
			require.NoError(t, err)
			req.Header.Set("Blade-Auth", "bearer "+token.AccessToken)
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

	const endpoint = vpnSettingsPath + "/operator-grant"

	// 1. 认证、跨租户、冻结与精确权限隔离
	require.Equal(t, http.StatusUnauthorized, call(http.MethodGet, endpoint, "", 0, "", "").Code)

	cross := call(http.MethodGet, endpoint, "", 1, "tenant-a", "tenant-b")
	require.Equal(t, xerr.Forbidden, decodeEnvelope(t, cross).Code)

	require.Equal(t, http.StatusForbidden, call(http.MethodGet, endpoint, "", 4, "tenant-a", "tenant-a").Code)
	require.Equal(t, http.StatusForbidden, call(http.MethodPost, endpoint, `{"enabled":false,"expectedVersion":0}`, 2, "tenant-a", "tenant-a").Code)
	require.Equal(t, http.StatusForbidden, call(http.MethodGet, endpoint, "", 3, "tenant-a", "tenant-a").Code)
	require.Equal(t, http.StatusForbidden, call(http.MethodGet, endpoint, "", 5, "tenant-a", "tenant-a").Code)
	require.Zero(t, rpcMock.getCalls)
	require.Zero(t, rpcMock.updateCalls)

	for _, path := range []string{endpoint, vpnSettingsPath + "/list", commerceSettingsPath + "/list"} {
		unauthorized := call(http.MethodGet, path, "", 0, "", "")
		require.Equal(t, http.StatusUnauthorized, unauthorized.Code)
		require.Equal(t, "no-store", unauthorized.Header().Get("Cache-Control"))
		disabled := call(http.MethodGet, path, "", 4, "tenant-a", "tenant-a")
		require.Equal(t, http.StatusForbidden, disabled.Code)
		require.Equal(t, "no-store", disabled.Header().Get("Cache-Control"))
	}
	unauthorizedCommerce := call(http.MethodGet, commerceSettingsPath+"/list", "", 2, "tenant-a", "tenant-a")
	require.Equal(t, http.StatusForbidden, unauthorizedCommerce.Code, "超管角色也须持有商城设置精确权限")
	noSystem := s.SystemClient
	s.SystemClient = nil
	systemDown := call(http.MethodGet, vpnSettingsPath+"/list", "", 1, "tenant-a", "tenant-a")
	require.Equal(t, http.StatusServiceUnavailable, systemDown.Code)
	require.Equal(t, "no-store", systemDown.Header().Get("Cache-Control"))
	s.SystemClient = noSystem

	// 2. VPNClient 为 nil 时，管理员仍可正常读取默认配置与权威刷新，并关闭/恢复开关
	resDefault := call(http.MethodGet, endpoint, "", 1, "tenant-a", "tenant-a")
	require.Equal(t, http.StatusOK, resDefault.Code)
	require.Equal(t, "no-store", resDefault.Header().Get("Cache-Control"))
	env := decodeEnvelope(t, resDefault)
	require.True(t, env.Success)
	require.Equal(t, settings.ReadCached, rpcMock.lastMode)
	require.Contains(t, string(env.Data), `"enabled":true`)
	require.Contains(t, string(env.Data), `"source":"default"`)
	require.Contains(t, string(env.Data), `"cacheMaxAgeSeconds":30`)
	require.Greater(t, sysMock.exactChecks, 0)

	resAuth := call(http.MethodGet, endpoint+"?mode=authoritative", "", 1, "tenant-a", "tenant-a")
	require.Equal(t, http.StatusOK, resAuth.Code)
	require.True(t, decodeEnvelope(t, resAuth).Success)
	require.Equal(t, settings.ReadAuthoritative, rpcMock.lastMode)

	// 3. 查询与更新严格输入校验
	for _, badQuery := range []string{endpoint + "?mode=invalid", endpoint + "?mode=", endpoint + "?extra=1"} {
		badRes := call(http.MethodGet, badQuery, "", 1, "tenant-a", "tenant-a")
		require.Equal(t, xerr.RequestParamError, decodeEnvelope(t, badRes).Code, badQuery)
	}

	invalidBodies := []string{
		`{"enabled":"false","expectedVersion":0}`,
		`{"enabled":0,"expectedVersion":0}`,
		`{"enabled":null,"expectedVersion":0}`,
		`{"enabled":false,"expectedVersion":null}`,
		`{"enabled":false}`,
		`{"expectedVersion":0}`,
		`{"enabled":false,"expectedVersion":-1}`,
		`{"enabled":false,"expectedVersion":1.5}`,
		`{"enabled":false,"expectedVersion":0,"extra":1}`,
		`{"enabled":false,"expectedVersion":0}{}`,
	}
	for _, body := range invalidBodies {
		badRes := call(http.MethodPost, endpoint, body, 1, "tenant-a", "tenant-a")
		require.Equal(t, xerr.RequestParamError, decodeEnvelope(t, badRes).Code, body)
	}
	require.Zero(t, rpcMock.updateCalls)

	// 4. 正常提交 expectedVersion=0, enabled=false，验证 int64 操作人 ID 字符串化
	saveRes := call(http.MethodPost, endpoint, `{"enabled":false,"expectedVersion":0}`, 1, "tenant-a", "tenant-a")
	require.Equal(t, http.StatusOK, saveRes.Code)
	require.Equal(t, "no-store", saveRes.Header().Get("Cache-Control"))
	saveEnv := decodeEnvelope(t, saveRes)
	require.True(t, saveEnv.Success)
	require.False(t, rpcMock.lastValue)
	require.Equal(t, int64(0), rpcMock.lastVer)
	require.Contains(t, string(saveEnv.Data), `"enabled":false`)
	require.Contains(t, string(saveEnv.Data), `"source":"tenant"`)
	require.Contains(t, string(saveEnv.Data), `"version":1`)
	require.Contains(t, string(saveEnv.Data), `"updatedBy":"9007199254740999"`)

	// 5. 错误码映射：版本冲突 (48302)、损坏数据 (48301)、不可用 (48303)
	rpcMock.updateErr = status.Error(codes.Aborted, "版本冲突")
	conflictEnv := decodeEnvelope(t, call(http.MethodPost, endpoint, `{"enabled":true,"expectedVersion":0}`, 1, "tenant-a", "tenant-a"))
	require.Equal(t, xerr.SettingsConflict, conflictEnv.Code)
	require.False(t, conflictEnv.Success)
	rpcMock.updateErr = nil

	rpcMock.getErr = status.Error(codes.DataLoss, "配置值无效")
	invalidDataEnv := decodeEnvelope(t, call(http.MethodGet, endpoint, "", 1, "tenant-a", "tenant-a"))
	require.Equal(t, xerr.SettingsInvalidData, invalidDataEnv.Code)
	rpcMock.getErr = nil

	rpcMock.getErr = status.Error(codes.Unavailable, "system unavailable")
	unavailEnv := decodeEnvelope(t, call(http.MethodGet, endpoint, "", 1, "tenant-a", "tenant-a"))
	require.Equal(t, xerr.SettingsUnavailable, unavailEnv.Code)
	rpcMock.getErr = nil

	// 6. 原样透传运营发放停用业务码 48304（不得改写为 400 或暴露 BIZ_ERR: 前缀）
	s.VPNClient = disabledGrantVPNMock{}
	grantRes := call(http.MethodPost, vpnSubscriptionsPath+"/grant",
		`{"ownerUserId":"22","panelId":"33","versionId":"9007199254740993","requestId":"disabled-grant-check-1"}`,
		1, "tenant-a", "tenant-a")
	grantEnv := decodeEnvelope(t, grantRes)
	require.Equal(t, xerr.VPNOperatorGrantDisabled, grantEnv.Code)
	require.False(t, grantEnv.Success)
	require.Contains(t, grantEnv.Msg, "暂停运营发放")
	require.NotContains(t, grantEnv.Msg, "BIZ_ERR")

	// 7. SettingsClient 未配置时显式返回 48303
	s.SettingsClient = nil
	noClientEnv := decodeEnvelope(t, call(http.MethodGet, endpoint, "", 1, "tenant-a", "tenant-a"))
	require.Equal(t, xerr.SettingsUnavailable, noClientEnv.Code)
}

func TestRuntimeSettingsListContract(t *testing.T) {
	s := svc.NewServiceContext(config.Config{Auth: config.AuthConfig{AccessSecret: "fixture-vpn-settings-secret-32chars"}})
	t.Cleanup(s.Close)
	s.SystemClient = &settingsSystemMock{}
	defs := append(vpnv1.SettingsDefinitions(), commercev1.SettingsDefinitions()...)
	backend := &settingsRPCMock{definitions: make(map[string]settings.Definition, len(defs))}
	for _, def := range defs {
		backend.definitions[def.Key] = def
	}
	s.SettingsClient = backend
	web := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1"})
	t.Cleanup(web.Stop)
	RegisterHandlers(web, s)
	token, err := s.JWTHandler.GenerateToken(jwt.TokenPayload{TenantID: "tenant-a", UserID: 1})
	require.NoError(t, err)
	call := func(method, path, body string) gatewayJSONEnvelope {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Blade-Auth", "bearer "+token.AccessToken)
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		out := httptest.NewRecorder()
		web.ServeHTTP(out, req)
		require.Equal(t, "no-store", out.Header().Get("Cache-Control"))
		return decodeEnvelope(t, out)
	}
	for _, test := range []struct {
		path string
		defs []settings.Definition
	}{{vpnSettingsPath, vpnv1.SettingsDefinitions()}, {commerceSettingsPath, commercev1.SettingsDefinitions()}} {
		res := call(http.MethodGet, test.path+"/list?mode=authoritative", "")
		require.True(t, res.Success, res.Msg)
		require.Equal(t, settings.ReadAuthoritative, backend.lastMode)
		var rows []struct {
			Key         string
			DisplayName string
			Description string
			UpdatedBy   string
		}
		require.NoError(t, json.Unmarshal(res.Data, &rows))
		require.Len(t, rows, len(test.defs))
		for i, def := range test.defs {
			require.Equal(t, def.Key, rows[i].Key)
			require.Equal(t, def.DisplayName, rows[i].DisplayName)
			require.Equal(t, def.Description, rows[i].Description)
			require.Equal(t, "0", rows[i].UpdatedBy)
		}
	}
	bad := call(http.MethodPost, commerceSettingsPath+"/item", `{"key":"vpn.subscription.self_link_enabled","enabled":false,"expectedVersion":0}`)
	require.Equal(t, xerr.RequestParamError, bad.Code)
	require.Zero(t, backend.updateCalls)
	backend.updateErr = xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsConflict, xerr.MapErrMsg(xerr.SettingsConflict)))
	conflict := call(http.MethodPost, vpnSettingsPath+"/item", `{"key":"vpn.subscription.self_link_enabled","enabled":false,"expectedVersion":0}`)
	require.Equal(t, xerr.SettingsConflict, conflict.Code)
	require.EqualValues(t, 1, backend.updateCalls)
}
