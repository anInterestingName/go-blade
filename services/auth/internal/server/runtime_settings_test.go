// Package server 验证 Auth 运行时开关、Fail-Closed 门控与多租户动态安全策略。
package server

import (
	"context"
	"sync"
	"testing"
	"time"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	pkgcaptcha "github.com/go-blade/pkg/captcha"
	"github.com/go-blade/pkg/jwt"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type capturedSettingsCall struct {
	method         string
	key            string
	readMode       settingsv1.ReadMode
	tenantID       string
	explicitTenant bool
	hasClaims      bool
	hasUserMeta    bool
}

type fakeRuntimeSettingsClient struct {
	settingsv1.SettingsServiceClient
	mu            sync.Mutex
	defaultSwitch map[string]bool
	tenantSwitch  map[string]map[string]bool
	defaultPolicy *settingsv1.GetRuntimeAuthSecurityPolicyResponse
	tenantPolicy  map[string]*settingsv1.GetRuntimeAuthSecurityPolicyResponse
	switchErr     error
	policyErr     error
	calls         []capturedSettingsCall
}

func newFakeRuntimeSettingsClient() *fakeRuntimeSettingsClient {
	return &fakeRuntimeSettingsClient{
		defaultSwitch: make(map[string]bool),
		tenantSwitch:  make(map[string]map[string]bool),
		tenantPolicy:  make(map[string]*settingsv1.GetRuntimeAuthSecurityPolicyResponse),
	}
}

func (f *fakeRuntimeSettingsClient) setSwitch(tenantID, key string, value bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if tenantID == "" {
		f.defaultSwitch[key] = value
		return
	}
	if f.tenantSwitch[tenantID] == nil {
		f.tenantSwitch[tenantID] = make(map[string]bool)
	}
	f.tenantSwitch[tenantID][key] = value
}

func (f *fakeRuntimeSettingsClient) setPolicy(tenantID string, maxAttempts, lockMinutes, pwdMinLen int32) {
	f.mu.Lock()
	defer f.mu.Unlock()
	resp := &settingsv1.GetRuntimeAuthSecurityPolicyResponse{
		MaxLoginAttempts:    maxAttempts,
		LockDurationMinutes: lockMinutes,
		PasswordMinLength:   pwdMinLen,
		Version:             1,
	}
	if tenantID == "" {
		f.defaultPolicy = resp
		return
	}
	f.tenantPolicy[tenantID] = resp
}

func (f *fakeRuntimeSettingsClient) setSwitchErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.switchErr = err
}

func (f *fakeRuntimeSettingsClient) setPolicyErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.policyErr = err
}

func (f *fakeRuntimeSettingsClient) resetCalls() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = nil
}

func (f *fakeRuntimeSettingsClient) snapshotCalls() []capturedSettingsCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]capturedSettingsCall, len(f.calls))
	copy(out, f.calls)
	return out
}

func (f *fakeRuntimeSettingsClient) recordCall(ctx context.Context, method, key string, mode settingsv1.ReadMode) string {
	explicitTid, explicitOK := tenant.ExplicitFromTenant(ctx)
	md, _ := metadata.FromOutgoingContext(ctx)
	f.calls = append(f.calls, capturedSettingsCall{
		method:         method,
		key:            key,
		readMode:       mode,
		tenantID:       explicitTid,
		explicitTenant: explicitOK,
		hasClaims:      jwt.FromClaims(ctx) != nil,
		hasUserMeta:    pkgrpc.HasUserIdentityMetadata(md),
	})
	return explicitTid
}

func (f *fakeRuntimeSettingsClient) GetRuntimeSetting(
	ctx context.Context,
	req *settingsv1.GetRuntimeSettingRequest,
	_ ...grpc.CallOption,
) (*settingsv1.GetRuntimeSettingResponse, error) {
	f.mu.Lock()
	tid := f.recordCall(ctx, "GetRuntimeSetting", req.GetKey(), req.GetReadMode())
	err := f.switchErr
	var (
		val      bool
		explicit bool
	)
	if m, ok := f.tenantSwitch[tid]; ok {
		if v, exists := m[req.GetKey()]; exists {
			val, explicit = v, true
		}
	}
	if !explicit {
		if v, exists := f.defaultSwitch[req.GetKey()]; exists {
			val, explicit = v, true
		}
	}
	f.mu.Unlock()

	if err != nil {
		return nil, err
	}
	for _, def := range authv1.SettingsDefinitions() {
		if def.Key != req.GetKey() {
			continue
		}
		if explicit {
			return &settingsv1.GetRuntimeSettingResponse{
				Record: &settingsv1.SettingRecord{
					Key:       def.Key,
					ValueType: settings.TypeBool,
					Source:    settings.SourceExplicit,
					Version:   1,
					Value:     &settingsv1.SettingRecord_BoolValue{BoolValue: val},
				},
			}, nil
		}
		return &settingsv1.GetRuntimeSettingResponse{
			Record: &settingsv1.SettingRecord{
				Key:       def.Key,
				ValueType: settings.TypeBool,
				Source:    settings.SourceDefault,
				Version:   0,
				Value:     &settingsv1.SettingRecord_BoolValue{BoolValue: def.DefaultBool},
			},
		}, nil
	}
	return nil, status.Errorf(codes.NotFound, "unknown auth setting key: %s", req.GetKey())
}

func (f *fakeRuntimeSettingsClient) GetRuntimeAuthSecurityPolicy(
	ctx context.Context,
	req *settingsv1.GetRuntimeAuthSecurityPolicyRequest,
	_ ...grpc.CallOption,
) (*settingsv1.GetRuntimeAuthSecurityPolicyResponse, error) {
	f.mu.Lock()
	tid := f.recordCall(ctx, "GetRuntimeAuthSecurityPolicy", "", req.GetReadMode())
	err := f.policyErr
	resp := f.tenantPolicy[tid]
	if resp == nil {
		resp = f.defaultPolicy
	}
	f.mu.Unlock()

	if err != nil {
		return nil, err
	}
	if resp == nil {
		return &settingsv1.GetRuntimeAuthSecurityPolicyResponse{
			MaxLoginAttempts:    5,
			LockDurationMinutes: 15,
			PasswordMinLength:   8,
			Version:             0,
		}, nil
	}
	return &settingsv1.GetRuntimeAuthSecurityPolicyResponse{
		MaxLoginAttempts:    resp.GetMaxLoginAttempts(),
		LockDurationMinutes: resp.GetLockDurationMinutes(),
		PasswordMinLength:   resp.GetPasswordMinLength(),
		Version:             resp.GetVersion(),
	}, nil
}

func fakeSettingsFromServer(t *testing.T, s *AuthServer) *fakeRuntimeSettingsClient {
	t.Helper()
	fake, ok := s.svcCtx.SettingsRPC.(*fakeRuntimeSettingsClient)
	if !ok || fake == nil {
		fake = newFakeRuntimeSettingsClient()
		s.UseSettingsClient(fake)
	}
	return fake
}

func assertBizErrorCode(t *testing.T, err error, wantCode int) {
	t.Helper()
	require.Error(t, err)
	gotCode, _, ok := xerr.ParseGrpcBizError(status.Convert(err).Message())
	require.True(t, ok, "期望编码业务错误码 %d，实际错误: %v", wantCode, err)
	require.Equal(t, wantCode, gotCode, "实际错误: %v", err)
}

func assertCleanMachineCalls(t *testing.T, calls []capturedSettingsCall) {
	t.Helper()
	require.NotEmpty(t, calls)
	for _, c := range calls {
		require.True(t, c.explicitTenant, "call %s(%s) 必须携带显式租户", c.method, c.key)
		require.False(t, c.hasClaims, "call %s(%s) 严禁携带用户 Claims", c.method, c.key)
		require.False(t, c.hasUserMeta, "call %s(%s) 严禁携带用户身份元数据", c.method, c.key)
	}
}

// TestRegisterRuntimeSwitch_ReadModesFailClosedAndLegacyIgnored 验证注册开关彻底收口至 SettingsService、
// 彻底忽略历史 Config.Auth.RegisterEnabled 与 blade_param.account.registerUser、分层读模式及动态密码长度。
func TestRegisterRuntimeSwitch_ReadModesFailClosedAndLegacyIgnored(t *testing.T) {
	s, db, _, _, _, sink := authFixture(t)
	require.NoError(t, db.AutoMigrate(&model.Tenant{}, &model.Param{}, &model.EmailFlow{}, &model.EmailRecovery{}))
	ctx := tenant.WithTenant(t.Context(), "100001")
	require.NoError(t, db.WithContext(ctx).Create(&model.Tenant{ID: 99, TenantID: "100001", Status: 1}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&model.Role{
		ID: 1001, TenantID: "100001", RoleName: "普通用户", RoleAlias: "user", Sort: 10, Status: 1, IsDeleted: 0,
	}).Error)

	// 即使同时设置了历史 YAML 开关和旧 blade_param.account.registerUser='true'，在受管开关关闭时也绝不得开放注册。
	s.svcCtx.Config.Auth.RegisterEnabled = true
	require.NoError(t, db.WithContext(ctx).Create(&model.Param{
		ID: 5001, TenantID: "100001", ParamName: "历史注册开关", ParamKey: "account.registerUser", ParamValue: "true", Status: 1, IsDeleted: 0,
	}).Error)

	fake := fakeSettingsFromServer(t, s)
	fake.setPolicy("100001", 5, 15, 12)

	// 带入用户 Claims 与出站用户元数据，验证 MachineRPCContext 全部剥离。
	dirtyCtx := jwt.WithClaims(
		metadata.NewOutgoingContext(ctx, metadata.Pairs(pkgrpc.MetadataUserID, "1", pkgrpc.MetadataAccount, "alice")),
		&jwt.BladeClaims{TenantID: "100001", UserID: 1, Account: "alice"},
	)

	// 1. GetRegisterConfig 使用 ReadCached，关闭态返回 enabled=false 且同步返回动态 passwordMinLength=12。
	fake.resetCalls()
	cfg, err := s.GetRegisterConfig(dirtyCtx, &authv1.GetRegisterConfigRequest{TenantId: "100001"})
	require.NoError(t, err)
	require.False(t, cfg.GetEnabled())
	require.EqualValues(t, 12, cfg.GetPasswordMinLength())
	calls := fake.snapshotCalls()
	assertCleanMachineCalls(t, calls)
	require.Len(t, calls, 2)
	require.Equal(t, authv1.KeyRegisterEnabled, calls[0].key)
	require.Equal(t, settings.ReadCached, calls[0].readMode)
	require.Equal(t, "100001", calls[0].tenantID)
	require.Equal(t, "GetRuntimeAuthSecurityPolicy", calls[1].method)
	require.Equal(t, settings.ReadCached, calls[1].readMode)

	// 2. CheckRegistration / SendRegistrationCode / Register 在关闭态均使用 ReadAuthoritative 并返回 48310。
	fake.resetCalls()
	_, err = s.CheckRegistration(dirtyCtx, &authv1.CheckRegistrationRequest{Field: "email", Value: "guest@example.test", ClientIp: "192.0.2.10"})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	assertBizErrorCode(t, err, xerr.AuthRegisterDisabled)

	cap1, err := pkgcaptcha.GenerateCaptcha(ctx, time.Minute)
	require.NoError(t, err)
	_, err = s.SendRegistrationCode(dirtyCtx, &authv1.SendRegistrationCodeRequest{
		Email: "guest@example.test", CaptchaKey: cap1.Key, CaptchaCode: cap1.Code, ClientIp: "192.0.2.10",
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	assertBizErrorCode(t, err, xerr.AuthRegisterDisabled)

	cap2, err := pkgcaptcha.GenerateCaptcha(ctx, time.Minute)
	require.NoError(t, err)
	_, err = s.Register(dirtyCtx, &authv1.RegisterRequest{
		Email: "guest@example.test", Password: "Password1234", ConfirmPassword: "Password1234", CaptchaKey: cap2.Key, CaptchaCode: cap2.Code,
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	assertBizErrorCode(t, err, xerr.AuthRegisterDisabled)

	writeCalls := fake.snapshotCalls()
	assertCleanMachineCalls(t, writeCalls)
	require.Len(t, writeCalls, 3)
	for _, c := range writeCalls {
		require.Equal(t, authv1.KeyRegisterEnabled, c.key)
		require.Equal(t, settings.ReadAuthoritative, c.readMode)
	}

	// 3. 上游 RPC 故障与 SettingsClient == nil 时严格 Fail-Closed。
	for _, mode := range []string{"rpc_error", "nil_client"} {
		t.Run(mode, func(t *testing.T) {
			if mode == "rpc_error" {
				s.UseSettingsClient(fake)
				fake.setSwitchErr(status.Error(codes.Unavailable, "system unavailable"))
			} else {
				s.UseSettingsClient(nil)
			}
			t.Cleanup(func() {
				fake.setSwitchErr(nil)
				s.UseSettingsClient(fake)
			})

			cfgOut, cfgErr := s.GetRegisterConfig(ctx, &authv1.GetRegisterConfigRequest{TenantId: "100001"})
			require.NoError(t, cfgErr)
			require.False(t, cfgOut.GetEnabled(), "配置探测不可用时必须 fail-closed 返回 false")

			_, checkErr := s.CheckRegistration(ctx, &authv1.CheckRegistrationRequest{Field: "email", Value: "guest@example.test", ClientIp: "192.0.2.11"})
			require.Equal(t, codes.Unavailable, status.Code(checkErr))
			assertBizErrorCode(t, checkErr, xerr.ServiceUnavailable)

			capSend, _ := pkgcaptcha.GenerateCaptcha(ctx, time.Minute)
			_, sendErr := s.SendRegistrationCode(ctx, &authv1.SendRegistrationCodeRequest{
				Email: "guest@example.test", CaptchaKey: capSend.Key, CaptchaCode: capSend.Code, ClientIp: "192.0.2.11",
			})
			require.Equal(t, codes.Unavailable, status.Code(sendErr))
			assertBizErrorCode(t, sendErr, xerr.ServiceUnavailable)

			capReg, _ := pkgcaptcha.GenerateCaptcha(ctx, time.Minute)
			_, regErr := s.Register(ctx, &authv1.RegisterRequest{
				Email: "guest@example.test", Password: "Password1234", ConfirmPassword: "Password1234", CaptchaKey: capReg.Key, CaptchaCode: capReg.Code,
			})
			require.Equal(t, codes.Unavailable, status.Code(regErr))
			assertBizErrorCode(t, regErr, xerr.ServiceUnavailable)
		})
	}

	// 3.1 开启注册开关但 GetRuntimeAuthSecurityPolicy 故障或 Client 为空时，Register 必须 fail-closed 拒绝（不得回退到 8 位放行）。
	fake.setSwitch("100001", authv1.KeyRegisterEnabled, true)
	fake.setPolicy("100001", 5, 15, 16)
	startPolicyFail := registrationStart(t, s, ctx, "", "policy-fail@example.test")
	fake.setPolicyErr(status.Error(codes.Unavailable, "policy rpc unavailable"))
	_, err = s.Register(ctx, &authv1.RegisterRequest{
		Email: "policy-fail@example.test", EmailCode: sink.code, Transaction: startPolicyFail.Transaction,
		Password: "Short123", ConfirmPassword: "Short123",
	})
	require.Equal(t, codes.Unavailable, status.Code(err))
	assertBizErrorCode(t, err, xerr.ServiceUnavailable)
	_, err = s.Register(ctx, &authv1.RegisterRequest{
		Email: "policy-fail@example.test", EmailCode: sink.code, Transaction: startPolicyFail.Transaction,
		Password: "StrongPassword12", ConfirmPassword: "StrongPassword12",
	})
	require.Equal(t, codes.Unavailable, status.Code(err))
	assertBizErrorCode(t, err, xerr.ServiceUnavailable)
	fake.setPolicyErr(nil)
	fake.setPolicy("100001", 5, 15, 12)
	fake.setSwitch("100001", authv1.KeyRegisterEnabled, false)

	// 4. 开启受管开关 auth.register.enabled 后允许注册，且按动态 password_min_length=12 拦截短密码、放行合规密码。
	fake.setSwitch("100001", authv1.KeyRegisterEnabled, true)
	cfgOn, err := s.GetRegisterConfig(ctx, &authv1.GetRegisterConfigRequest{TenantId: "100001"})
	require.NoError(t, err)
	require.True(t, cfgOn.GetEnabled())
	require.EqualValues(t, 12, cfgOn.GetPasswordMinLength())

	start := registrationStart(t, s, ctx, "", "policy-pwd@example.test")
	_, err = s.Register(ctx, &authv1.RegisterRequest{
		Email: "policy-pwd@example.test", EmailCode: sink.code, Transaction: start.Transaction,
		Password: "Short1234", ConfirmPassword: "Short1234",
	})
	require.Error(t, err)
	assertBizErrorCode(t, err, xerr.RequestParamError)

	regResp, err := s.Register(ctx, &authv1.RegisterRequest{
		Email: "policy-pwd@example.test", EmailCode: sink.code, Transaction: start.Transaction,
		Password: "LongEnough12", ConfirmPassword: "LongEnough12",
	})
	require.NoError(t, err)
	require.Equal(t, "policy-pwd@example.test", regResp.GetAccount())
}

// TestPasswordResetRuntimeSwitch_ReadModesFailClosedAndPasswordPolicy 验证找回密码开关的分层读写、
// 48311 业务码拒绝、Fail-Closed 及重置密码动态最小长度校验。
func TestPasswordResetRuntimeSwitch_ReadModesFailClosedAndPasswordPolicy(t *testing.T) {
	s, db, ctx, inbox := resetFixture(t)
	require.NoError(t, db.Create(&model.Tenant{ID: 2, TenantID: "100002", Status: 1}).Error)
	fake := fakeSettingsFromServer(t, s)

	// 1. 默认开启且邮件就绪时 GetEmailLoginConfig 返回 enabled=true & passwordResetEnabled=true（ReadCached）。
	dirtyCtx := jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 1})
	fake.resetCalls()
	cfg, err := s.GetEmailLoginConfig(dirtyCtx, nil)
	require.NoError(t, err)
	require.True(t, cfg.GetEnabled())
	require.True(t, cfg.GetPasswordResetEnabled())
	calls := fake.snapshotCalls()
	assertCleanMachineCalls(t, calls)
	require.Len(t, calls, 1)
	require.Equal(t, authv1.KeyPasswordResetEnabled, calls[0].key)
	require.Equal(t, settings.ReadCached, calls[0].readMode)

	// 2. 仅对 100001 关闭 auth.password_reset.enabled -> GetEmailLoginConfig 反映 false，Send/Confirm 返回 48311。
	fake.setSwitch("100001", authv1.KeyPasswordResetEnabled, false)
	cfgOff, err := s.GetEmailLoginConfig(ctx, nil)
	require.NoError(t, err)
	require.True(t, cfgOff.GetEnabled())
	require.False(t, cfgOff.GetPasswordResetEnabled())

	// 隔离租户 100002 仍保持开启。
	cfgOther, err := s.GetEmailLoginConfig(tenant.WithTenant(t.Context(), "100002"), nil)
	require.NoError(t, err)
	require.True(t, cfgOther.GetPasswordResetEnabled())

	fake.resetCalls()
	_, err = s.SendPasswordResetCode(dirtyCtx, resetCaptcha(t, ctx, resetEmail))
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	assertBizErrorCode(t, err, xerr.AuthPasswordResetDisabled)

	_, err = s.ConfirmPasswordReset(dirtyCtx, &authv1.ConfirmPasswordResetRequest{
		Email: resetEmail, Transaction: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		EmailCode: "123456", NewPassword: "NewPassword12", ConfirmPassword: "NewPassword12",
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	assertBizErrorCode(t, err, xerr.AuthPasswordResetDisabled)

	authCalls := fake.snapshotCalls()
	assertCleanMachineCalls(t, authCalls)
	require.Len(t, authCalls, 2)
	for _, c := range authCalls {
		require.Equal(t, authv1.KeyPasswordResetEnabled, c.key)
		require.Equal(t, settings.ReadAuthoritative, c.readMode)
	}

	// 3. 上游不可用与 SettingsClient == nil 时严格 Fail-Closed。
	fake.setSwitchErr(status.Error(codes.Unavailable, "settings down"))
	cfgErr, err := s.GetEmailLoginConfig(ctx, nil)
	require.NoError(t, err)
	require.True(t, cfgErr.GetEnabled())
	require.False(t, cfgErr.GetPasswordResetEnabled())

	_, err = s.SendPasswordResetCode(ctx, resetCaptcha(t, ctx, resetEmail))
	require.Equal(t, codes.Unavailable, status.Code(err))
	assertBizErrorCode(t, err, xerr.ServiceUnavailable)
	_, err = s.ConfirmPasswordReset(ctx, &authv1.ConfirmPasswordResetRequest{Email: resetEmail})
	require.Equal(t, codes.Unavailable, status.Code(err))
	assertBizErrorCode(t, err, xerr.ServiceUnavailable)
	fake.setSwitchErr(nil)

	s.UseSettingsClient(nil)
	cfgNil, err := s.GetEmailLoginConfig(ctx, nil)
	require.NoError(t, err)
	require.False(t, cfgNil.GetPasswordResetEnabled())
	_, err = s.SendPasswordResetCode(ctx, resetCaptcha(t, ctx, resetEmail))
	require.Equal(t, codes.Unavailable, status.Code(err))
	assertBizErrorCode(t, err, xerr.ServiceUnavailable)
	s.UseSettingsClient(fake)

	// 4. 重新开启并设置动态 password_min_length=12，验证 ConfirmPasswordReset 拒绝 10 位密码、策略读失败时 fail-closed，以及放行 12 位密码。
	fake.setSwitch("100001", authv1.KeyPasswordResetEnabled, true)
	fake.setPolicy("100001", 5, 15, 12)
	proof := startReset(t, s, ctx, resetEmail, inbox)
	fake.setPolicyErr(status.Error(codes.Unavailable, "policy rpc unavailable"))
	_, err = s.ConfirmPasswordReset(ctx, &authv1.ConfirmPasswordResetRequest{
		Email: proof.Email, Transaction: proof.Transaction, EmailCode: proof.EmailCode,
		NewPassword: "TenChars12", ConfirmPassword: "TenChars12",
	})
	require.Equal(t, codes.Unavailable, status.Code(err))
	assertBizErrorCode(t, err, xerr.ServiceUnavailable)
	fake.setPolicyErr(nil)

	_, err = s.ConfirmPasswordReset(ctx, &authv1.ConfirmPasswordResetRequest{
		Email: proof.Email, Transaction: proof.Transaction, EmailCode: proof.EmailCode,
		NewPassword: "TenChars12", ConfirmPassword: "TenChars12",
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	out, err := s.ConfirmPasswordReset(ctx, &authv1.ConfirmPasswordResetRequest{
		Email: proof.Email, Transaction: proof.Transaction, EmailCode: proof.EmailCode,
		NewPassword: "TwelveChars1", ConfirmPassword: "TwelveChars1",
	})
	require.NoError(t, err)
	require.True(t, out.GetReset_())
}

// TestBrowserSessionRememberSwitch_DualGateFailClosedAndExistingSessionsUnaffected 验证保持登录双门控、
// 48312 拒绝、Fail-Closed，以及关闭租户开关后既有会话仍可正常刷新和登出。
func TestBrowserSessionRememberSwitch_DualGateFailClosedAndExistingSessionsUnaffected(t *testing.T) {
	s, _ := browserFixture(t)
	ctx := tenant.WithTenant(t.Context(), "100001")
	dirtyCtx := jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 1})
	fake := fakeSettingsFromServer(t, s)

	// 1. 部署开关 BrowserSessionEnabled == false 时，Config 直接返回 false 且不触发 Settings RPC；Login 返回 48312。
	s.svcCtx.Config.Auth.BrowserSessionEnabled = false
	fake.resetCalls()
	cfgDeployOff, err := s.GetBrowserSessionConfig(dirtyCtx, nil)
	require.NoError(t, err)
	require.False(t, cfgDeployOff.GetEnabled())
	require.Empty(t, fake.snapshotCalls())

	capDeployOff, err := pkgcaptcha.GenerateCaptcha(ctx, time.Minute)
	require.NoError(t, err)
	_, err = s.LoginBrowserSession(dirtyCtx, &authv1.BrowserSessionLoginRequest{
		RememberLogin: true,
		Login:         &authv1.LoginRequest{TenantId: "100001", Account: "alice", Password: "safe-password", CaptchaKey: capDeployOff.Key, CaptchaCode: capDeployOff.Code},
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	assertBizErrorCode(t, err, xerr.AuthRememberLoginDisabled)

	// 2. 双门控均开启时 Config 使用 ReadCached 返回 true，Login 使用 ReadAuthoritative 建会话。
	s.svcCtx.Config.Auth.BrowserSessionEnabled = true
	fake.resetCalls()
	cfgOn, err := s.GetBrowserSessionConfig(dirtyCtx, nil)
	require.NoError(t, err)
	require.True(t, cfgOn.GetEnabled())
	cfgCalls := fake.snapshotCalls()
	assertCleanMachineCalls(t, cfgCalls)
	require.Len(t, cfgCalls, 1)
	require.Equal(t, authv1.KeyRememberLoginEnabled, cfgCalls[0].key)
	require.Equal(t, settings.ReadCached, cfgCalls[0].readMode)

	fake.resetCalls()
	existing := browserLogin(t, s, true)
	loginCalls := fake.snapshotCalls()
	assertCleanMachineCalls(t, loginCalls)
	require.Equal(t, authv1.KeyRememberLoginEnabled, loginCalls[0].key)
	require.Equal(t, settings.ReadAuthoritative, loginCalls[0].readMode)

	// 3. 关闭租户开关 auth.login.remember_enabled -> Config 返回 false、新建会话拒绝并返回 48312，
	// 但既有会话仍可正常 Refresh 与 Logout。
	fake.setSwitch("100001", authv1.KeyRememberLoginEnabled, false)
	cfgTenantOff, err := s.GetBrowserSessionConfig(ctx, nil)
	require.NoError(t, err)
	require.False(t, cfgTenantOff.GetEnabled())

	capTenantOff, err := pkgcaptcha.GenerateCaptcha(ctx, time.Minute)
	require.NoError(t, err)
	_, err = s.LoginBrowserSession(dirtyCtx, &authv1.BrowserSessionLoginRequest{
		RememberLogin: true,
		Login:         &authv1.LoginRequest{TenantId: "100001", Account: "alice", Password: "safe-password", CaptchaKey: capTenantOff.Key, CaptchaCode: capTenantOff.Code},
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	assertBizErrorCode(t, err, xerr.AuthRememberLoginDisabled)

	rotated, err := s.RefreshBrowserSession(ctx, &authv1.BrowserSessionCredentialRequest{Credential: existing.GetCredential()})
	require.NoError(t, err)
	require.NotEmpty(t, rotated.GetAccessToken())
	logoutOut, err := s.LogoutBrowserSession(ctx, &authv1.BrowserSessionCredentialRequest{Credential: rotated.GetCredential()})
	require.NoError(t, err)
	require.True(t, logoutOut.GetRevoked())

	// 4. Settings RPC 故障与 nil 时严格 Fail-Closed。
	fake.setSwitchErr(status.Error(codes.Unavailable, "settings down"))
	cfgErr, err := s.GetBrowserSessionConfig(ctx, nil)
	require.NoError(t, err)
	require.False(t, cfgErr.GetEnabled())
	capErr, _ := pkgcaptcha.GenerateCaptcha(ctx, time.Minute)
	_, err = s.LoginBrowserSession(ctx, &authv1.BrowserSessionLoginRequest{
		RememberLogin: true,
		Login:         &authv1.LoginRequest{TenantId: "100001", Account: "alice", Password: "safe-password", CaptchaKey: capErr.Key, CaptchaCode: capErr.Code},
	})
	require.Equal(t, codes.Unavailable, status.Code(err))
	assertBizErrorCode(t, err, xerr.ServiceUnavailable)
	fake.setSwitchErr(nil)

	s.UseSettingsClient(nil)
	cfgNil, err := s.GetBrowserSessionConfig(ctx, nil)
	require.NoError(t, err)
	require.False(t, cfgNil.GetEnabled())
	capNil, _ := pkgcaptcha.GenerateCaptcha(ctx, time.Minute)
	_, err = s.LoginBrowserSession(ctx, &authv1.BrowserSessionLoginRequest{
		RememberLogin: true,
		Login:         &authv1.LoginRequest{TenantId: "100001", Account: "alice", Password: "safe-password", CaptchaKey: capNil.Key, CaptchaCode: capNil.Code},
	})
	require.Equal(t, codes.Unavailable, status.Code(err))
	assertBizErrorCode(t, err, xerr.ServiceUnavailable)
}

// TestMultiTenantDynamicLoginProtector_ThresholdsClampingAndFallback 验证多租户防爆破阈值实时按租户生效、
// 越界值安全夹紧 [3,20]/[5,120]min、上游故障保守回退 (5,15min) 及 UnlockAccounts 联动。
func TestMultiTenantDynamicLoginProtector_ThresholdsClampingAndFallback(t *testing.T) {
	s, db, _, _, _, _ := authFixture(t)
	s.svcCtx.Config.Auth.LegacyUserIdentity = true
	// 故意设置极端历史静态配置，验证其不会压过运行时策略或绕过安全兜底。
	s.svcCtx.Config.Auth.MaxLoginAttempts = 100
	s.svcCtx.Config.Auth.LoginLockDuration = 1

	pwdHash, err := model.HashPassword("safe-password")
	require.NoError(t, err)
	ctxB := tenant.WithTenant(t.Context(), "100002")
	ctxC := tenant.WithTenant(t.Context(), "100003")
	ctxD := tenant.WithTenant(t.Context(), "100004")
	require.NoError(t, db.WithContext(ctxB).Create(&model.User{ID: 2, TenantID: "100002", Account: "bob", Password: pwdHash, Name: "Bob", Status: 1}).Error)
	require.NoError(t, db.WithContext(ctxC).Create(&model.User{ID: 3, TenantID: "100003", Account: "carol", Password: pwdHash, Name: "Carol", Status: 1}).Error)
	require.NoError(t, db.WithContext(ctxD).Create(&model.User{ID: 4, TenantID: "100004", Account: "dave", Password: pwdHash, Name: "Dave", Status: 1}).Error)

	fake := fakeSettingsFromServer(t, s)
	fake.setPolicy("100001", 3, 5, 8)    // 租户 A：3 次 / 5 分钟
	fake.setPolicy("100002", 6, 30, 8)   // 租户 B：6 次 / 30 分钟
	fake.setPolicy("100003", 1, 2, 4)    // 租户 C：低于下限 -> 夹紧至 3 次 / 5 分钟
	fake.setPolicy("100004", 0, 999, 64) // 租户 D：0 次回退默认 5 次，999 分钟夹紧至 120 分钟

	attemptWrongLogin := func(ctx context.Context, tenantID, account string) error {
		capPair, capErr := pkgcaptcha.GenerateCaptcha(ctx, time.Minute)
		require.NoError(t, capErr)
		_, loginErr := s.Login(ctx, &authv1.LoginRequest{
			TenantId:    tenantID,
			Account:     account,
			Password:    "wrong-password",
			CaptchaKey:  capPair.Key,
			CaptchaCode: capPair.Code,
		})
		return loginErr
	}

	// 1. 租户 A（3 次 / 5 分钟）：前 2 次报密码错误，第 3 次触发锁定并输出 3 次 / 5 分钟提示。
	ctxA := tenant.WithTenant(t.Context(), "100001")
	fake.resetCalls()
	for i := 0; i < 2; i++ {
		assertBizErrorCode(t, attemptWrongLogin(ctxA, "100001", "alice"), xerr.PasswordError)
	}
	lockErrA := attemptWrongLogin(ctxA, "100001", "alice")
	assertBizErrorCode(t, lockErrA, xerr.AccountLocked)
	require.Contains(t, lockErrA.Error(), "3 次")
	require.Contains(t, lockErrA.Error(), "5 分钟")
	callsA := fake.snapshotCalls()
	assertCleanMachineCalls(t, callsA)
	for _, c := range callsA {
		require.Equal(t, "GetRuntimeAuthSecurityPolicy", c.method)
		require.Equal(t, settings.ReadCached, c.readMode)
		require.Equal(t, "100001", c.tenantID)
	}

	// 验证 Hydra AcceptLoginChallenge 共享同一租户级动态防爆破状态与阈值。
	s.svcCtx.HydraClient = &jointHydra{}
	capHydra, err := pkgcaptcha.GenerateCaptcha(ctxA, time.Minute)
	require.NoError(t, err)
	_, hydraLockErr := s.AcceptLoginChallenge(ctxA, &authv1.AcceptLoginChallengeRequest{
		LoginChallenge: "hydra-lock-check",
		TenantId:       "100001",
		Account:        "alice",
		Password:       "safe-password",
		CaptchaKey:     capHydra.Key,
		CaptchaCode:    capHydra.Code,
	})
	assertBizErrorCode(t, hydraLockErr, xerr.AccountLocked)
	require.Contains(t, hydraLockErr.Error(), "3 次")
	require.Contains(t, hydraLockErr.Error(), "5 分钟")

	// 管理员解锁后立即恢复可登录。
	unlockResp, err := s.UnlockAccounts(ctxA, &authv1.UnlockAccountsRequest{TenantId: "100001", Accounts: []string{"alice"}})
	require.NoError(t, err)
	require.EqualValues(t, 1, unlockResp.GetUnlocked())

	// 2. 租户 B（6 次 / 30 分钟）：前 5 次不锁定，第 6 次触发锁定并输出 6 次 / 30 分钟提示。
	for i := 0; i < 5; i++ {
		assertBizErrorCode(t, attemptWrongLogin(ctxB, "100002", "bob"), xerr.PasswordError)
	}
	lockErrB := attemptWrongLogin(ctxB, "100002", "bob")
	assertBizErrorCode(t, lockErrB, xerr.AccountLocked)
	require.Contains(t, lockErrB.Error(), "6 次")
	require.Contains(t, lockErrB.Error(), "30 分钟")

	// 3. 租户 C（1 次 / 2 分钟 -> 夹紧至 3 次 / 5 分钟）。
	for i := 0; i < 2; i++ {
		assertBizErrorCode(t, attemptWrongLogin(ctxC, "100003", "carol"), xerr.PasswordError)
	}
	lockErrC := attemptWrongLogin(ctxC, "100003", "carol")
	assertBizErrorCode(t, lockErrC, xerr.AccountLocked)
	require.Contains(t, lockErrC.Error(), "3 次")
	require.Contains(t, lockErrC.Error(), "5 分钟")

	// 4. 租户 D（0 次 -> 保守默认 5 次，999 分钟 -> 夹紧 120 分钟）。
	for i := 0; i < 4; i++ {
		assertBizErrorCode(t, attemptWrongLogin(ctxD, "100004", "dave"), xerr.PasswordError)
	}
	lockErrD := attemptWrongLogin(ctxD, "100004", "dave")
	assertBizErrorCode(t, lockErrD, xerr.AccountLocked)
	require.Contains(t, lockErrD.Error(), "5 次")
	require.Contains(t, lockErrD.Error(), "120 分钟")

	// 5. SettingsRPC 故障时保守回退 (5, 15min)，绝不放行无限暴力尝试。
	fake.setPolicyErr(status.Error(codes.Unavailable, "system timeout"))
	for i := 0; i < 4; i++ {
		assertBizErrorCode(t, attemptWrongLogin(ctxA, "100001", "alice"), xerr.PasswordError)
	}
	lockErrFallback := attemptWrongLogin(ctxA, "100001", "alice")
	assertBizErrorCode(t, lockErrFallback, xerr.AccountLocked)
	require.Contains(t, lockErrFallback.Error(), "5 次")
	require.Contains(t, lockErrFallback.Error(), "15 分钟")
}
