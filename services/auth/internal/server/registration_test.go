// Package server 验证注册查重、用途隔离及注册绑定原子性。
package server

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	pkgcaptcha "github.com/go-blade/pkg/captcha"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

func registrationFixture(t *testing.T) (*AuthServer, context.Context, *inbox) {
	t.Helper()
	s, db, _, _, _, sink := authFixture(t)
	require.NoError(t, db.AutoMigrate(&model.Tenant{}, &model.Param{}, &model.EmailFlow{}, &model.EmailRecovery{}))
	return enableRegistrationFixture(t, s, sink)
}

func enableRegistrationFixture(t *testing.T, s *AuthServer, sink *inbox) (*AuthServer, context.Context, *inbox) {
	t.Helper()
	ctx := tenant.WithTenant(t.Context(), "100001")
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).Create(&model.Tenant{ID: 99, TenantID: "100001", Status: 1}).Error)
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).Create(&model.Role{
		ID:        1001,
		TenantID:  "100001",
		RoleName:  "普通用户",
		RoleAlias: "user",
		Sort:      10,
		Status:    1,
		IsDeleted: 0,
	}).Error)
	fakeSettingsFromServer(t, s).setSwitch("", authv1.KeyRegisterEnabled, true)
	s.svcCtx.Config.Auth.PasswordEmailRequired = true
	return s, ctx, sink
}

// TestRegistrationEmailAccount 验证注册仅使用邮箱，跨租户查重且邮箱密码可签发保持登录会话。
func TestRegistrationEmailAccount(t *testing.T) {
	s, ctx, sink := registrationFixture(t)
	require.NoError(t, s.svcCtx.DB.AutoMigrate(&model.BrowserSession{}, &model.ConsumedSessionCredential{}))
	verifyRegistrationEmailAccount(t, s, ctx, sink)
}

func verifyRegistrationEmailAccount(t *testing.T, s *AuthServer, ctx context.Context, sink *inbox) {
	t.Helper()
	s.svcCtx.Config.Auth.PasswordEmailRequired = false
	s.svcCtx.Config.Auth.BrowserSessionEnabled = true
	db := s.svcCtx.DB
	foreign := tenant.WithTenant(t.Context(), "100002")
	require.NoError(t, db.WithContext(foreign).Create(&model.Tenant{ID: 100, TenantID: "100002", Status: 1}).Error)
	email := strings.Repeat("long", 13) + "@example.test"
	start := registrationStart(t, s, ctx, "", " "+strings.ToUpper(email)+" ")
	req := &authv1.RegisterRequest{Password: "Secret1234", ConfirmPassword: "Secret1234", Email: email, EmailCode: sink.code, Transaction: start.Transaction}
	out, err := s.Register(ctx, req)
	require.NoError(t, err)
	require.Equal(t, email, out.Account)
	var user model.User
	require.NoError(t, db.WithContext(ctx).Where("account = ?", email).First(&user).Error)
	require.Equal(t, email, user.Email)
	var binding model.EmailBinding
	require.NoError(t, db.WithContext(ctx).Where("user_id = ?", user.ID).First(&binding).Error)
	require.Equal(t, user.Email, binding.Email)
	check, err := s.CheckRegistration(foreign, &authv1.CheckRegistrationRequest{Field: "email", Value: strings.ToUpper(email), ClientIp: "192.0.2.18"})
	require.NoError(t, err)
	require.False(t, check.Available)
	captcha, err := pkgcaptcha.GenerateCaptcha(foreign, time.Minute)
	require.NoError(t, err)
	_, err = s.SendRegistrationCode(foreign, &authv1.SendRegistrationCodeRequest{Email: email, CaptchaKey: captcha.Key, CaptchaCode: captcha.Code, ClientIp: "192.0.2.18"})
	require.ErrorContains(t, err, "邮箱已被使用")
	_, err = s.Register(ctx, req)
	require.Error(t, err)
	_, err = s.Login(ctx, &authv1.LoginRequest{Account: "old-username", Password: req.Password})
	require.ErrorContains(t, err, "邮箱")
	_, err = s.Login(foreign, &authv1.LoginRequest{Account: email, Password: req.Password})
	require.Error(t, err)
	_, err = s.SendEmailCode(ctx, &authv1.SendEmailCodeRequest{Purpose: "login", Email: email})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	login := &authv1.LoginRequest{Account: " " + strings.ToUpper(email) + " ", Password: req.Password}
	_, err = s.Login(ctx, login)
	require.NoError(t, err)
	backend := &jointHydra{}
	s.svcCtx.HydraClient = backend
	redirect, err := s.AcceptLoginChallenge(ctx, &authv1.AcceptLoginChallengeRequest{LoginChallenge: "email-password-login", Account: email, Password: req.Password})
	require.NoError(t, err)
	require.NotEmpty(t, redirect.RedirectTo)
	require.Equal(t, 1, backend.accepted)
	session, err := s.LoginBrowserSession(ctx, &authv1.BrowserSessionLoginRequest{Login: login, RememberLogin: true})
	require.NoError(t, err)
	require.True(t, session.Remembered)
	require.EqualValues(t, 30*24*3600, session.AbsoluteExpiresAt-session.AuthenticatedAt)
}

// TestEmailAccountVerifiedChange 验证通过两个邮箱的验证码才会同步更换登录账号并提升安全修订号。
func TestEmailAccountVerifiedChange(t *testing.T) {
	s, ctx, sink := jointFixture(t)
	verifyEmailAccountChange(t, s, ctx, sink)
}

func verifyEmailAccountChange(t *testing.T, s *AuthServer, ctx context.Context, sink *inbox) {
	t.Helper()
	s.svcCtx.Config.Auth.PasswordEmailRequired = false
	ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 1})
	db := s.svcCtx.DB.WithContext(ctx)
	const original = "login@example.test"
	const target = "updated@example.test"
	require.NoError(t, db.Model(&model.User{}).Where("id = ?", 1).UpdateColumns(map[string]any{"account": original, "email": original}).Error)
	started := beginJoint(t, s, ctx, "bind", "", target, "")
	require.Equal(t, "verify_original", started.NextAction)
	request := &authv1.VerifyEmailCodeRequest{Purpose: "bind", Password: "safe-password", Transaction: started.Transaction, Code: sink.code}
	next, err := s.VerifyEmailCode(ctx, request)
	require.NoError(t, err)
	require.Equal(t, "verify_target", next.NextAction)
	var user model.User
	require.NoError(t, db.First(&user, 1).Error)
	require.Equal(t, original, user.Account)
	request.Transaction, request.Code = next.Transaction, sink.code
	result, err := s.VerifyEmailCode(ctx, request)
	require.NoError(t, err)
	require.True(t, result.Accepted)
	require.NoError(t, db.First(&user, 1).Error)
	require.Equal(t, target, user.Account)
	require.Equal(t, target, user.Email)
	require.EqualValues(t, 1, user.SecurityRevision)
	_, err = s.Login(ctx, &authv1.LoginRequest{Account: original, Password: request.Password})
	require.Error(t, err)
	_, err = s.Login(ctx, &authv1.LoginRequest{Account: target, Password: request.Password})
	require.NoError(t, err)
}

// TestRegistrationRollback 验证绑定写入失败不会留下账号或消费注册凭证。
func TestRegistrationRollback(t *testing.T) {
	s, ctx, sink := registrationFixture(t)
	start := registrationStart(t, s, ctx, "atomic.user", "atomic@example.test")
	req := &authv1.RegisterRequest{Account: "atomic.user", Password: "Secret1234", ConfirmPassword: "Secret1234", Email: "atomic@example.test", EmailCode: sink.code, Transaction: start.Transaction}
	db := s.svcCtx.DB
	require.NoError(t, db.Callback().Create().Before("gorm:create").Register("registration-binding-failure", func(tx *gorm.DB) {
		if tx.Statement.Table == "blade_auth_email_binding" {
			tx.AddError(errors.New("synthetic binding failure"))
		}
	}))
	_, err := s.Register(ctx, req)
	require.Error(t, err)
	var count int64
	require.NoError(t, db.WithContext(ctx).Model(&model.User{}).Where("account = ?", req.Account).Count(&count).Error)
	require.Zero(t, count)
	require.NoError(t, db.WithContext(ctx).Model(&model.EmailCode{}).Count(&count).Error)
	require.EqualValues(t, 1, count)
	require.NoError(t, db.Callback().Create().Remove("registration-binding-failure"))
	_, err = s.Register(ctx, req)
	require.NoError(t, err)
}

// TestRegistrationIdentityAndExpiry 验证证明不能跨账号或租户使用且过期必拒绝。
func TestRegistrationIdentityAndExpiry(t *testing.T) {
	s, ctx, sink := registrationFixture(t)
	start := registrationStart(t, s, ctx, "proof.user", "proof@example.test")
	req := &authv1.RegisterRequest{Account: "other.user", Password: "Secret1234", ConfirmPassword: "Secret1234", Email: "proof@example.test", EmailCode: sink.code, Transaction: start.Transaction}
	_, err := s.Register(ctx, req)
	require.Error(t, err)
	req.Account = "proof.user"
	require.NoError(t, s.svcCtx.DB.Create(&model.Tenant{ID: 100, TenantID: "100002", Status: 1}).Error)
	_, err = s.Register(tenant.WithTenant(t.Context(), "100002"), req)
	require.Error(t, err)
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).Model(&model.EmailCode{}).Where("1=1").UpdateColumn("expires_at", time.Now().Unix()-1).Error)
	_, err = s.Register(ctx, req)
	require.Error(t, err)
	var count int64
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).Model(&model.User{}).Where("account = ?", req.Account).Count(&count).Error)
	require.Zero(t, count)
}

func registrationStart(t *testing.T, s *AuthServer, ctx context.Context, account, email string) *authv1.EmailCodeResponse {
	t.Helper()
	captcha, err := pkgcaptcha.GenerateCaptcha(ctx, time.Minute)
	require.NoError(t, err)
	out, err := s.SendRegistrationCode(ctx, &authv1.SendRegistrationCodeRequest{Account: account, Email: email, CaptchaKey: captcha.Key, CaptchaCode: captcha.Code, ClientIp: "192.0.2.12"})
	require.NoError(t, err)
	require.True(t, out.Accepted)
	return out
}

// TestRegistrationVerifiedAtomic 验证成功即绑定，重放不会重复创建账号。
func TestRegistrationVerifiedAtomic(t *testing.T) {
	s, ctx, sink := registrationFixture(t)
	start := registrationStart(t, s, ctx, "new.user", " New@Example.Test ")
	req := &authv1.RegisterRequest{Account: "new.user", Password: "Secret1234", ConfirmPassword: "Secret1234", Email: "new@example.test", EmailCode: sink.code, Transaction: start.Transaction}
	out, err := s.Register(ctx, req)
	require.NoError(t, err)
	require.Equal(t, "LOGIN", out.NextAction)
	var user model.User
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).Where("account = ?", req.Account).First(&user).Error)
	var binding model.EmailBinding
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).Where("user_id = ?", user.ID).First(&binding).Error)
	require.Equal(t, "new@example.test", binding.Email)
	require.Equal(t, user.EmailRevision, binding.ProfileRevision)
	_, err = s.Register(ctx, req)
	require.Error(t, err)
}

// TestRegistrationRequiresEmailProof 验证未验证邮箱不能创建半完成账号。
func TestRegistrationRequiresEmailProof(t *testing.T) {
	s, ctx, _ := registrationFixture(t)
	captcha, err := pkgcaptcha.GenerateCaptcha(ctx, time.Minute)
	require.NoError(t, err)
	_, err = s.Register(ctx, &authv1.RegisterRequest{Account: "unverified", Password: "Secret1234", ConfirmPassword: "Secret1234", CaptchaKey: captcha.Key, CaptchaCode: captcha.Code})
	require.Error(t, err)
	var count int64
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).Model(&model.User{}).Where("account = ?", "unverified").Count(&count).Error)
	require.Zero(t, count)
}

// TestRegistrationProofIsolation 验证次数、账号邮箱租户绑定、投递失败及事务回滚。
func TestRegistrationProofIsolation(t *testing.T) {
	s, ctx, sink := registrationFixture(t)
	start := registrationStart(t, s, ctx, "new.user", "new@example.test")
	code := sink.code
	req := &authv1.RegisterRequest{Account: "new.user", Password: "Secret1234", ConfirmPassword: "Secret1234", Email: "other@example.test", EmailCode: code, Transaction: start.Transaction}
	_, err := s.Register(ctx, req)
	require.Error(t, err)
	req.Email = "new@example.test"
	req.EmailCode = "wrong!"
	for i := 0; i < 5; i++ {
		_, err = s.Register(ctx, req)
		require.Error(t, err)
	}
	req.EmailCode = code
	_, err = s.Register(ctx, req)
	require.Error(t, err)
	var count int64
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).Model(&model.User{}).Where("account = ?", req.Account).Count(&count).Error)
	require.Zero(t, count)
}

// TestRegistrationAvailability 验证规范化、已占用邮箱和租户隔离。
func TestRegistrationAvailability(t *testing.T) {
	s, ctx, _ := registrationFixture(t)
	for _, c := range []struct {
		field, value string
		available    bool
	}{
		{"account", " Alice ", false}, {"account", "new.user", true},
		{"email", "LEGACY@example.test", false}, {"email", "free@example.test", true},
	} {
		out, err := s.CheckRegistration(ctx, &authv1.CheckRegistrationRequest{Field: c.field, Value: c.value, ClientIp: "192.0.2.12"})
		require.NoError(t, err)
		require.Equal(t, c.available, out.Available)
	}
	sink := s.svcCtx.MailSender.(*inbox)
	sink.fail = true
	captcha, err := pkgcaptcha.GenerateCaptcha(ctx, time.Minute)
	require.NoError(t, err)
	_, err = s.SendRegistrationCode(ctx, &authv1.SendRegistrationCodeRequest{Account: "new.user", Email: "free@example.test", CaptchaKey: captcha.Key, CaptchaCode: captcha.Code, ClientIp: "192.0.2.12"})
	require.Error(t, err)
	var count int64
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).Model(&model.EmailCode{}).Count(&count).Error)
	require.Zero(t, count)
}

// TestRegistrationStrictUserRoleOnly 验证自注册仅匹配启用状态的 role_alias="user" 角色，禁止兜底其他角色或允许无角色注册。
func TestRegistrationStrictUserRoleOnly(t *testing.T) {
	registerCandidate := func(t *testing.T, s *AuthServer, ctx context.Context, sink *inbox, email string) error {
		t.Helper()
		start := registrationStart(t, s, ctx, "", email)
		_, err := s.Register(ctx, &authv1.RegisterRequest{
			Email:           email,
			EmailCode:       sink.code,
			Transaction:     start.Transaction,
			Password:        "Secret1234",
			ConfirmPassword: "Secret1234",
		})
		return err
	}

	t.Run("rejects_when_only_non_user_roles_exist", func(t *testing.T) {
		s, db, _, _, _, sink := authFixture(t)
		require.NoError(t, db.AutoMigrate(&model.Tenant{}, &model.Param{}, &model.EmailFlow{}, &model.EmailRecovery{}))
		ctx := tenant.WithTenant(t.Context(), "100001")
		require.NoError(t, db.WithContext(ctx).Create(&model.Tenant{ID: 99, TenantID: "100001", Status: 1}).Error)
		require.NoError(t, db.WithContext(ctx).Create(&model.Role{ID: 201, TenantID: "100001", RoleName: "运维", RoleAlias: "ops", Sort: 1, Status: 1, IsDeleted: 0}).Error)
		require.NoError(t, db.WithContext(ctx).Create(&model.Role{ID: 202, TenantID: "100001", RoleName: "超管", RoleAlias: "administrator", Sort: 2, Status: 1, IsDeleted: 0}).Error)
		fakeSettingsFromServer(t, s).setSwitch("100001", authv1.KeyRegisterEnabled, true)

		err := registerCandidate(t, s, ctx, sink, "no-user-role@example.test")
		require.Error(t, err)
		require.Equal(t, codes.PermissionDenied, status.Code(err))

		var count int64
		require.NoError(t, db.WithContext(ctx).Model(&model.User{}).Where("email = ?", "no-user-role@example.test").Count(&count).Error)
		require.Zero(t, count)
	})

	t.Run("rejects_disabled_or_deleted_user_role", func(t *testing.T) {
		s, db, _, _, _, sink := authFixture(t)
		require.NoError(t, db.AutoMigrate(&model.Tenant{}, &model.Param{}, &model.EmailFlow{}, &model.EmailRecovery{}))
		ctx := tenant.WithTenant(t.Context(), "100001")
		require.NoError(t, db.WithContext(ctx).Create(&model.Tenant{ID: 99, TenantID: "100001", Status: 1}).Error)
		require.NoError(t, db.WithContext(ctx).Create(&model.Role{ID: 301, TenantID: "100001", RoleName: "停用普通用户", RoleAlias: "user", Sort: 1, Status: 2, IsDeleted: 0}).Error)
		require.NoError(t, db.WithContext(ctx).Create(&model.Role{ID: 302, TenantID: "100001", RoleName: "已删普通用户", RoleAlias: "user", Sort: 2, Status: 1, IsDeleted: 1}).Error)
		fakeSettingsFromServer(t, s).setSwitch("100001", authv1.KeyRegisterEnabled, true)

		err := registerCandidate(t, s, ctx, sink, "inactive-user-role@example.test")
		require.Error(t, err)
		require.Equal(t, codes.PermissionDenied, status.Code(err))

		var count int64
		require.NoError(t, db.WithContext(ctx).Model(&model.User{}).Where("email = ?", "inactive-user-role@example.test").Count(&count).Error)
		require.Zero(t, count)
	})

	t.Run("binds_active_user_role_even_with_higher_sort", func(t *testing.T) {
		s, db, _, _, _, sink := authFixture(t)
		require.NoError(t, db.AutoMigrate(&model.Tenant{}, &model.Param{}, &model.EmailFlow{}, &model.EmailRecovery{}))
		ctx := tenant.WithTenant(t.Context(), "100001")
		require.NoError(t, db.WithContext(ctx).Create(&model.Tenant{ID: 99, TenantID: "100001", Status: 1}).Error)
		require.NoError(t, db.WithContext(ctx).Create(&model.Role{ID: 401, TenantID: "100001", RoleName: "审计员", RoleAlias: "auditor", Sort: 1, Status: 1, IsDeleted: 0}).Error)
		require.NoError(t, db.WithContext(ctx).Create(&model.Role{ID: 402, TenantID: "100001", RoleName: "普通用户", RoleAlias: "user", Sort: 99, Status: 1, IsDeleted: 0}).Error)
		fakeSettingsFromServer(t, s).setSwitch("100001", authv1.KeyRegisterEnabled, true)

		err := registerCandidate(t, s, ctx, sink, "active-user-role@example.test")
		require.NoError(t, err)

		var created model.User
		require.NoError(t, db.WithContext(ctx).Where("email = ?", "active-user-role@example.test").First(&created).Error)
		require.Equal(t, "402", created.RoleID)
	})
}
