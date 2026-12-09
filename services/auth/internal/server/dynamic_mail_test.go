package server

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	mailv1 "github.com/go-blade/api/proto/mail/v1"
	pkgcaptcha "github.com/go-blade/pkg/captcha"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/jwt"
	pkgmail "github.com/go-blade/pkg/mail"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/auth/internal/config"
	"github.com/go-blade/services/auth/internal/mail"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/go-blade/services/auth/internal/svc"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type capturedDynamicMail struct {
	req       *mailv1.SendMailRequest
	hasClaims bool
	tenantID  string
}

type fakeSystemMailClient struct {
	mailv1.MailServiceClient
	mu             sync.Mutex
	availableByTid map[string]bool
	defaultAvail   bool
	statusErr      error
	statusCalls    int
	lastStatusCtx  bool
	sendErr        error
	sendUnaccepted bool
	sent           chan capturedDynamicMail
}

func newFakeSystemMailClient(defaultAvail bool) *fakeSystemMailClient {
	return &fakeSystemMailClient{
		availableByTid: make(map[string]bool),
		defaultAvail:   defaultAvail,
		sent:           make(chan capturedDynamicMail, 16),
	}
}

func (f *fakeSystemMailClient) setAvailable(tenantID string, avail bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if tenantID == "" {
		f.defaultAvail = avail
		return
	}
	f.availableByTid[tenantID] = avail
}

func (f *fakeSystemMailClient) setStatusErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.statusErr = err
}

func (f *fakeSystemMailClient) setSendFailure(err error, unaccepted bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sendErr = err
	f.sendUnaccepted = unaccepted
}

func (f *fakeSystemMailClient) GetRuntimeStatus(ctx context.Context, req *mailv1.GetRuntimeStatusRequest, _ ...grpc.CallOption) (*mailv1.GetRuntimeStatusResponse, error) {
	f.mu.Lock()
	f.statusCalls++
	f.lastStatusCtx = jwt.FromClaims(ctx) != nil
	err := f.statusErr
	avail := f.defaultAvail
	if specific, ok := f.availableByTid[req.GetTenantId()]; ok {
		avail = specific
	}
	f.mu.Unlock()
	if err != nil {
		return nil, err
	}
	source := pkgmail.SourceUnconfigured
	if avail {
		source = pkgmail.SourceCustom
	}
	return &mailv1.GetRuntimeStatusResponse{
		Available:       avail,
		ChannelMode:     pkgmail.ChannelModeCustom,
		EffectiveSource: source,
		Provider:        pkgmail.ProviderSMTP,
	}, nil
}

func (f *fakeSystemMailClient) SendMail(ctx context.Context, req *mailv1.SendMailRequest, _ ...grpc.CallOption) (*mailv1.SendMailResponse, error) {
	f.mu.Lock()
	err := f.sendErr
	unaccepted := f.sendUnaccepted
	f.mu.Unlock()

	f.sent <- capturedDynamicMail{
		req:       req,
		hasClaims: jwt.FromClaims(ctx) != nil,
		tenantID:  tenant.FromTenant(ctx),
	}
	if err != nil {
		return nil, err
	}
	return &mailv1.SendMailResponse{
		Accepted: !unaccepted,
		Provider: pkgmail.ProviderSMTP,
	}, nil
}

func (f *fakeSystemMailClient) nextSent(t *testing.T) capturedDynamicMail {
	t.Helper()
	select {
	case msg := <-f.sent:
		return msg
	case <-time.After(3 * time.Second):
		t.Fatal("等待 System MailService.SendMail 超时")
		return capturedDynamicMail{}
	}
}

func dynamicMailFixture(t *testing.T, defaultAvail bool) (*AuthServer, context.Context, *fakeSystemMailClient) {
	t.Helper()
	s, db, _, _, _, _ := authFixture(t)
	require.NoError(t, db.AutoMigrate(&model.Tenant{}, &model.Param{}, &model.EmailFlow{}, &model.EmailRecovery{}))
	ctx := tenant.WithTenant(t.Context(), "100001")
	require.NoError(t, db.Create(&model.Tenant{ID: 99, TenantID: "100001", Status: 1}).Error)
	// 验证后台启用通道时无需依赖 Auth 本地静态 SMTP 配置或 Config.Email.Enabled。
	s.svcCtx.Config.Email = mail.Config{
		Enabled:    false,
		HMACSecret: strings.Repeat("h", 32),
	}
	fakeMail := newFakeSystemMailClient(defaultAvail)
	s.svcCtx.UseMailClient(fakeMail)
	t.Cleanup(func() {
		s.svcCtx.Close()
	})
	return s, ctx, fakeMail
}

// TestDynamicEmailLoginConfigViaMailService 验证 GetEmailLoginConfig 实时跟随 MailService.GetRuntimeStatus、
// 多租户隔离、上游异常 Fail-Closed 及 EMAIL_HMAC_SECRET 本地前置门控。
func TestDynamicEmailLoginConfigViaMailService(t *testing.T) {
	s, ctx, fakeMail := dynamicMailFixture(t, false)

	// 1. 初始未配置邮件通道时返回 disabled。
	cfg, err := s.GetEmailLoginConfig(ctx, nil)
	require.NoError(t, err)
	require.False(t, cfg.GetEnabled())

	// 2. 后台启用通道后无需重启 auth 立即返回 enabled（即使本地 Config.Email.Enabled 为 false 且无 SMTP_*）。
	fakeMail.setAvailable("100001", true)
	fakeMail.setAvailable("100002", false)

	// 带入已登录用户上下文，验证探测调用仍剥离用户 Claims。
	authUserCtx := jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 1})
	cfg, err = s.GetEmailLoginConfig(authUserCtx, nil)
	require.NoError(t, err)
	require.True(t, cfg.GetEnabled())
	require.True(t, cfg.GetPasswordResetEnabled())
	fakeMail.mu.Lock()
	require.False(t, fakeMail.lastStatusCtx, "GetRuntimeStatus 严禁携带用户 Claims")
	fakeMail.mu.Unlock()

	// 3. 租户隔离：100002 未启用通道时仍为 disabled。
	cfgOther, err := s.GetEmailLoginConfig(tenant.WithTenant(t.Context(), "100002"), nil)
	require.NoError(t, err)
	require.False(t, cfgOther.GetEnabled())

	// 4. 上游 MailService 异常时严格 Fail-Closed。
	fakeMail.setStatusErr(status.Error(codes.Unavailable, "system down"))
	cfgErr, err := s.GetEmailLoginConfig(ctx, nil)
	require.NoError(t, err)
	require.False(t, cfgErr.GetEnabled())
	fakeMail.setStatusErr(nil)

	// 5. 缺少或过短的 EMAIL_HMAC_SECRET 即使邮件通道已就绪也必须保持 disabled 且不发无谓 RPC。
	fakeMail.mu.Lock()
	callsBefore := fakeMail.statusCalls
	fakeMail.mu.Unlock()
	s.svcCtx.Config.Email.HMACSecret = "too-short"
	cfgNoHMAC, err := s.GetEmailLoginConfig(ctx, nil)
	require.NoError(t, err)
	require.False(t, cfgNoHMAC.GetEnabled())
	fakeMail.mu.Lock()
	require.Equal(t, callsBefore, fakeMail.statusCalls, "缺少 EMAIL_HMAC_SECRET 时不应调用远程 GetRuntimeStatus")
	fakeMail.mu.Unlock()

	// 6. 无 MailClient 时回退本地 SMTP / 测试桩检查（保持向后兼容）。
	s.svcCtx.UseMailClient(nil)
	s.svcCtx.Config.Email = mail.Config{Enabled: true, HMACSecret: strings.Repeat("h", 32)}
	s.svcCtx.MailSender = &inbox{}
	cfgFallback, err := s.GetEmailLoginConfig(ctx, nil)
	require.NoError(t, err)
	require.True(t, cfgFallback.GetEnabled())
	s.svcCtx.Config.Email.Enabled = false
	cfgFallbackOff, err := s.GetEmailLoginConfig(ctx, nil)
	require.NoError(t, err)
	require.False(t, cfgFallbackOff.GetEnabled())
}

// TestDynamicMailSceneWiringAllAuthFlows 验证登录、注册、首次绑定、双阶段改绑与找回密码全部提交精确场景编码与 ephemeral=true。
func TestDynamicMailSceneWiringAllAuthFlows(t *testing.T) {
	t.Run("legacy login and bind", func(t *testing.T) {
		s, ctx, fakeMail := dynamicMailFixture(t, true)
		s.svcCtx.Config.Auth.LegacyUserIdentity = true
		actorCtx := jwt.WithClaims(i18n.WithLocale(ctx, i18n.LocaleEN), &jwt.BladeClaims{TenantID: "100001", UserID: 1})

		require.NoError(t, sendCode(t, s, actorCtx, "bind@example.test", "bind"))
		bindMsg := fakeMail.nextSent(t)
		require.False(t, bindMsg.hasClaims)
		require.Equal(t, "100001", bindMsg.tenantID)
		require.Equal(t, pkgmail.SceneAuthBindEmailCode, bindMsg.req.GetSceneCode())
		require.Equal(t, pkgmail.LocaleENUS, bindMsg.req.GetLocale())
		require.Equal(t, "bind@example.test", bindMsg.req.GetTo())
		require.True(t, bindMsg.req.GetEphemeral())
		require.Equal(t, "5", bindMsg.req.GetVariables()["expiresMinutes"])
		require.Equal(t, "bind@example.test", bindMsg.req.GetVariables()["email"])
		bindCode := bindMsg.req.GetVariables()["code"]
		require.Len(t, bindCode, 6)

		_, err := s.VerifyEmailCode(actorCtx, &authv1.VerifyEmailCodeRequest{
			Email: "bind@example.test", Purpose: "bind", Code: bindCode,
		})
		require.NoError(t, err)

		resetEmailRate(t, s.svcCtx.DB)
		require.NoError(t, sendCode(t, s, ctx, "bind@example.test", "login"))
		loginMsg := fakeMail.nextSent(t)
		require.Equal(t, pkgmail.SceneAuthLoginCode, loginMsg.req.GetSceneCode())
		require.Equal(t, pkgmail.LocaleZHCN, loginMsg.req.GetLocale())
		require.True(t, loginMsg.req.GetEphemeral())
	})

	t.Run("federated login enroll and two-stage rebind", func(t *testing.T) {
		s, ctx, fakeMail := dynamicMailFixture(t, true)
		s.svcCtx.Config.Auth.PasswordEmailRequired = true

		// 首次登记 enroll -> auth.bind_email_code
		enrollStart := beginJoint(t, s, ctx, "enroll", "alice", "first@example.test", "")
		enrollMsg := fakeMail.nextSent(t)
		require.Equal(t, pkgmail.SceneAuthBindEmailCode, enrollMsg.req.GetSceneCode())
		require.Equal(t, "first@example.test", enrollMsg.req.GetTo())
		require.True(t, enrollMsg.req.GetEphemeral())

		_, err := s.VerifyEmailCode(ctx, &authv1.VerifyEmailCodeRequest{
			Purpose: "enroll", Account: "alice", Password: "safe-password",
			Transaction: enrollStart.Transaction, Code: enrollMsg.req.GetVariables()["code"],
		})
		require.NoError(t, err)

		// 联合认证登录 login -> auth.login_code
		loginStart := beginJoint(t, s, ctx, "login", "alice", "", "")
		loginMsg := fakeMail.nextSent(t)
		require.Equal(t, pkgmail.SceneAuthLoginCode, loginMsg.req.GetSceneCode())
		require.Equal(t, "first@example.test", loginMsg.req.GetTo())
		require.True(t, loginMsg.req.GetEphemeral())
		_, err = s.Login(ctx, &authv1.LoginRequest{
			Account: "alice", Password: "safe-password",
			Transaction: loginStart.Transaction, EmailCode: loginMsg.req.GetVariables()["code"],
		})
		require.NoError(t, err)

		// 双阶段改绑：原邮箱 bind_source + 新邮箱 bind_target -> 均为 auth.bind_email_code
		resetEmailRate(t, s.svcCtx.DB)
		actorCtx := jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 1})
		rebindStart := beginJoint(t, s, actorCtx, "bind", "", "second@example.test", "")
		sourceMsg := fakeMail.nextSent(t)
		require.False(t, sourceMsg.hasClaims)
		require.Equal(t, pkgmail.SceneAuthBindEmailCode, sourceMsg.req.GetSceneCode())
		require.Equal(t, "first@example.test", sourceMsg.req.GetTo())
		require.True(t, sourceMsg.req.GetEphemeral())

		stage2, err := s.VerifyEmailCode(actorCtx, &authv1.VerifyEmailCodeRequest{
			Purpose: "bind", Password: "safe-password",
			Transaction: rebindStart.Transaction, Code: sourceMsg.req.GetVariables()["code"],
		})
		require.NoError(t, err)
		require.Equal(t, "verify_target", stage2.NextAction)
		targetMsg := fakeMail.nextSent(t)
		require.False(t, targetMsg.hasClaims)
		require.Equal(t, pkgmail.SceneAuthBindEmailCode, targetMsg.req.GetSceneCode())
		require.Equal(t, "second@example.test", targetMsg.req.GetTo())
		require.True(t, targetMsg.req.GetEphemeral())
	})

	t.Run("registration and password reset", func(t *testing.T) {
		s, ctx, fakeMail := dynamicMailFixture(t, true)
		require.NoError(t, s.svcCtx.DB.WithContext(ctx).Create(&model.Role{
			ID:        1001,
			TenantID:  "100001",
			RoleName:  "普通用户",
			RoleAlias: "user",
			Sort:      10,
			Status:    1,
			IsDeleted: 0,
		}).Error)
		fakeSettingsFromServer(t, s).setSwitch("100001", authv1.KeyRegisterEnabled, true)
		enCtx := i18n.WithLocale(ctx, i18n.LocaleEN)

		// 注册 -> auth.register_code
		regStart := registrationStart(t, s, enCtx, "", "newbie@example.test")
		regMsg := fakeMail.nextSent(t)
		require.Equal(t, "100001", regMsg.req.GetTenantId())
		require.Equal(t, pkgmail.SceneAuthRegisterCode, regMsg.req.GetSceneCode())
		require.Equal(t, pkgmail.LocaleENUS, regMsg.req.GetLocale())
		require.Equal(t, "newbie@example.test", regMsg.req.GetTo())
		require.True(t, regMsg.req.GetEphemeral())

		_, err := s.Register(enCtx, &authv1.RegisterRequest{
			Email: "newbie@example.test", EmailCode: regMsg.req.GetVariables()["code"],
			Transaction: regStart.Transaction, Password: "Password123", ConfirmPassword: "Password123",
		})
		require.NoError(t, err)

		// 密码重置 -> auth.reset_password_code
		resetEmailRate(t, s.svcCtx.DB)
		resetOut, err := s.SendPasswordResetCode(enCtx, resetCaptcha(t, enCtx, "newbie@example.test"))
		require.NoError(t, err)
		require.True(t, resetOut.GetAccepted())
		resetMsg := fakeMail.nextSent(t)
		require.Equal(t, "100001", resetMsg.req.GetTenantId())
		require.Equal(t, pkgmail.SceneAuthResetPasswordCode, resetMsg.req.GetSceneCode())
		require.Equal(t, pkgmail.LocaleENUS, resetMsg.req.GetLocale())
		require.Equal(t, "newbie@example.test", resetMsg.req.GetTo())
		require.True(t, resetMsg.req.GetEphemeral())
	})
}

// TestDynamicMailAsyncFailureRevokesNonceAndFlow 验证异步 MailService.SendMail 失败或未受理时，
// Dispatcher 失败回调准确撤销 EmailCode nonce 与 EmailFlow 事务。
func TestDynamicMailAsyncFailureRevokesNonceAndFlow(t *testing.T) {
	t.Run("legacy email code revoked on rpc failure", func(t *testing.T) {
		s, ctx, fakeMail := dynamicMailFixture(t, true)
		s.svcCtx.Config.Auth.LegacyUserIdentity = true
		fakeMail.setSendFailure(status.Error(codes.Unavailable, "smtp down"), false)
		actorCtx := jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 1})

		require.NoError(t, sendCode(t, s, actorCtx, "fail@example.test", "bind"))
		_ = fakeMail.nextSent(t)
		require.NoError(t, s.svcCtx.MailQueue.Close(ctx))

		var count int64
		require.NoError(t, s.svcCtx.DB.WithContext(ctx).Model(&model.EmailCode{}).Count(&count).Error)
		require.Zero(t, count, "异步发信失败必须撤销 EmailCode nonce")
	})

	t.Run("registration code revoked on unaccepted response", func(t *testing.T) {
		s, ctx, fakeMail := dynamicMailFixture(t, true)
		fakeSettingsFromServer(t, s).setSwitch("100001", authv1.KeyRegisterEnabled, true)
		fakeMail.setSendFailure(nil, true)

		_ = registrationStart(t, s, ctx, "", "fail-reg@example.test")
		_ = fakeMail.nextSent(t)
		require.NoError(t, s.svcCtx.MailQueue.Close(ctx))

		var count int64
		require.NoError(t, s.svcCtx.DB.WithContext(ctx).Model(&model.EmailCode{}).Count(&count).Error)
		require.Zero(t, count, "MailService 未受理时必须撤销注册验证码")
	})

	t.Run("password reset flow revoked on rpc failure", func(t *testing.T) {
		s, ctx, fakeMail := dynamicMailFixture(t, true)
		require.NoError(t, s.svcCtx.DB.WithContext(ctx).Model(&model.User{}).Where("id = ?", 1).
			Updates(map[string]any{"account": "reset-fail@example.test", "email": "reset-fail@example.test"}).Error)
		fakeMail.setSendFailure(status.Error(codes.FailedPrecondition, "channel disabled"), false)

		_, err := s.SendPasswordResetCode(ctx, resetCaptcha(t, ctx, "reset-fail@example.test"))
		require.NoError(t, err)
		_ = fakeMail.nextSent(t)
		require.NoError(t, s.svcCtx.MailQueue.Close(ctx))

		var count int64
		require.NoError(t, s.svcCtx.DB.WithContext(ctx).Model(&model.EmailFlow{}).Count(&count).Error)
		require.Zero(t, count, "异步发信失败必须撤销密码重置 EmailFlow")
	})

	t.Run("federated login flow revoked on rpc failure", func(t *testing.T) {
		s, ctx, fakeMail := dynamicMailFixture(t, true)
		s.svcCtx.Config.Auth.PasswordEmailRequired = true
		require.NoError(t, s.svcCtx.DB.WithContext(ctx).Create(&model.EmailBinding{
			ID: 15, TenantID: "100001", UserID: 1, Email: "joint-fail@example.test",
		}).Error)
		fakeMail.setSendFailure(status.Error(codes.Unavailable, "mail timeout"), false)

		captcha, err := pkgcaptcha.GenerateCaptcha(ctx, time.Minute)
		require.NoError(t, err)
		out, err := s.SendEmailCode(ctx, &authv1.SendEmailCodeRequest{
			Purpose: "login", Account: "alice", Password: "safe-password",
			CaptchaKey: captcha.Key, CaptchaCode: captcha.Code, ClientIp: "192.0.2.1",
		})
		require.NoError(t, err)
		require.True(t, out.GetAccepted())
		_ = fakeMail.nextSent(t)
		require.NoError(t, s.svcCtx.MailQueue.Close(ctx))

		var count int64
		require.NoError(t, s.svcCtx.DB.WithContext(ctx).Model(&model.EmailFlow{}).Count(&count).Error)
		require.Zero(t, count, "异步发信失败必须撤销联合认证 EmailFlow")
	})
}

// TestServiceContextWiresMailClientOnSystemUpstream 验证配置 System 上游后 ServiceContext 自动装配 MailClient、SystemSender 与 MailQueue。
func TestServiceContextWiresMailClientOnSystemUpstream(t *testing.T) {
	c := config.Config{
		Auth: config.AuthConfig{
			AccessSecret:  strings.Repeat("k", 32),
			AccessExpire:  3600,
			RefreshExpire: 7200,
			Issuer:        "blade",
		},
	}
	c.Upstreams.System = pkgrpc.ClientConfig{Target: "127.0.0.1:19002", Timeout: 5000}

	svcCtx := svc.NewServiceContext(c)
	t.Cleanup(svcCtx.Close)

	require.NotNil(t, svcCtx.SystemClient)
	require.NotNil(t, svcCtx.SettingsRPC)
	require.NotNil(t, svcCtx.SettingsClient)
	require.NotNil(t, svcCtx.MailClient)
	_, isSystemSender := svcCtx.MailSender.(*mail.SystemSender)
	require.True(t, isSystemSender, "配置 System 上游时 MailSender 必须为 *mail.SystemSender")
	require.NotNil(t, svcCtx.MailQueue)
}
