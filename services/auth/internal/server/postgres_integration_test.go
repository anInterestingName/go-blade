//go:build integration

package server

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	pkgcaptcha "github.com/go-blade/pkg/captcha"
	"github.com/go-blade/pkg/migration/testkit"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// TestIntegration_AuthPostgreSQL 检验版本化结构上的注册、登录、邮箱凭证和客户端目录。
func TestIntegration_AuthPostgreSQL(t *testing.T) {
	fixture := func(t *testing.T) *gorm.DB {
		t.Helper()
		return testkit.PostgreSQLDatabase(t, filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations"))
	}
	registration := func(t *testing.T) (*AuthServer, *gorm.DB, context.Context, *inbox) {
		t.Helper()
		s, db, _, _, _, sink := authFixtureForDB(t, fixture(t))
		require.NoError(t, db.Exec("UPDATE blade_param SET param_value = 'true' WHERE tenant_id = '000000' AND param_key = 'account.registerUser'").Error)
		s, ctx, sink := enableRegistrationFixture(t, s, sink)
		return s, db, ctx, sink
	}
	t.Run("注册与邮箱登录", func(t *testing.T) {
		s, _, ctx, sink := registration(t)
		verifyRegistrationEmailAccount(t, s, ctx, sink)
	})
	t.Run("并发单次注册与删除复用", func(t *testing.T) {
		s, db, ctx, sink := registration(t)
		s.svcCtx.Config.Auth.PasswordEmailRequired = false
		const email = "concurrent-registration@example.test"
		start := registrationStart(t, s, ctx, "", email)
		req := &authv1.RegisterRequest{Password: "Secret1234", ConfirmPassword: "Secret1234", Email: email, EmailCode: sink.code, Transaction: start.Transaction}
		ready, done := make(chan struct{}), make(chan error, 2)
		for range 2 {
			go func() {
				<-ready
				_, err := s.Register(ctx, req)
				done <- err
			}()
		}
		close(ready)
		a, b := <-done, <-done
		require.True(t, (a == nil) != (b == nil), "验证码必须只消费一次，错误为 %v、%v", a, b)
		var user model.User
		require.NoError(t, db.WithContext(ctx).Where("account = ?", email).Take(&user).Error)
		var count int64
		require.NoError(t, db.WithContext(ctx).Model(&model.EmailBinding{}).Where("user_id = ?", user.ID).Count(&count).Error)
		require.EqualValues(t, 1, count)
		foreign := tenant.WithTenant(ctx, "100002")
		require.NoError(t, db.WithContext(foreign).Create(&model.Tenant{ID: 100, TenantID: "100002", TenantName: "隔离租户", Status: 1}).Error)
		check := func(want bool) {
			out, err := s.CheckRegistration(foreign, &authv1.CheckRegistrationRequest{Field: "email", Value: " " + strings.ToUpper(email) + " ", ClientIp: "192.0.2.27"})
			require.NoError(t, err)
			require.Equal(t, want, out.Available)
		}
		check(false)
		require.NoError(t, db.WithContext(ctx).Model(&user).UpdateColumn("is_deleted", 1).Error)
		check(true)
	})
	t.Run("双阶段更换邮箱", func(t *testing.T) {
		s, _, ctx, _, _, sink := authFixtureForDB(t, fixture(t))
		s, ctx, sink = enableJointFixture(t, s, ctx, sink)
		verifyEmailAccountChange(t, s, ctx, sink)
	})
	t.Run("相同登录槽重发替换旧凭证", func(t *testing.T) {
		s, db, ctx, _, _, sink := authFixtureForDB(t, fixture(t))
		s, ctx, sink = enableJointFixture(t, s, ctx, sink)
		first := beginJoint(t, s, ctx, "login", "alice", "", "")
		oldCode := sink.code
		var before model.EmailFlow
		require.NoError(t, db.WithContext(ctx).First(&before).Error)
		// 模拟发送窗口到期，同时保留仍有效的旧登录凭证。
		require.NoError(t, db.Exec(`UPDATE blade_auth_email_rate SET expires_at=0 WHERE tenant_id='100001'`).Error)
		second := beginJoint(t, s, ctx, "login", "alice", "", "")
		require.NotEqual(t, first.Transaction, second.Transaction)
		var after model.EmailFlow
		require.NoError(t, db.WithContext(ctx).First(&after).Error)
		require.Equal(t, before.Slot, after.Slot)
		require.NotEqual(t, before.Key, after.Key)
		login := &authv1.LoginRequest{Account: "alice", Password: "safe-password", Transaction: first.Transaction, EmailCode: oldCode}
		_, err := s.Login(ctx, login)
		require.Error(t, err)
		login.Transaction, login.EmailCode = second.Transaction, sink.code
		_, err = s.Login(ctx, login)
		require.NoError(t, err)
	})
	t.Run("历史账号尾随空格", func(t *testing.T) {
		s, db, ctx, _, _, _ := authFixtureForDB(t, fixture(t))
		s.svcCtx.Config.Auth.LegacyUserIdentity = true
		require.NoError(t, db.WithContext(ctx).Model(&model.User{}).Where("id = ?", 1).UpdateColumn("account", "Alice ").Error)
		captcha, err := pkgcaptcha.GenerateCaptcha(ctx, time.Minute)
		require.NoError(t, err)
		out, err := s.Login(ctx, &authv1.LoginRequest{Account: " ALICE ", Password: "safe-password", CaptchaKey: captcha.Key, CaptchaCode: captcha.Code})
		require.NoError(t, err)
		require.NotEmpty(t, out.GetTokenResult().GetAccessToken())
		require.NoError(t, db.WithContext(ctx).Create(&model.Tenant{ID: 99, TenantID: "100001", TenantName: "旧账号租户", Status: 1}).Error)
		s.svcCtx.Config.Auth.BrowserSessionEnabled = true
		captcha, err = pkgcaptcha.GenerateCaptcha(ctx, time.Minute)
		require.NoError(t, err)
		session, err := s.LoginBrowserSession(ctx, &authv1.BrowserSessionLoginRequest{Login: &authv1.LoginRequest{
			Account: "alice", Password: "safe-password", CaptchaKey: captcha.Key, CaptchaCode: captcha.Code,
		}, RememberLogin: true})
		require.NoError(t, err)
		_, err = s.LogoutBrowserSession(ctx, &authv1.BrowserSessionCredentialRequest{Credential: session.Credential})
		require.NoError(t, err)
		_, err = s.RefreshBrowserSession(ctx, &authv1.BrowserSessionCredentialRequest{Credential: session.Credential})
		require.Error(t, err)
	})
	t.Run("客户端目录与恢复", func(t *testing.T) {
		s, db, ctx, actor, backend, _ := authFixtureForDB(t, fixture(t))
		verifyClientsRecoveryAndPermissions(t, s, db, ctx, actor, backend)
		const historicID = int64(9007199254740993)
		require.NoError(t, db.Exec(`INSERT INTO blade_auth_client (id, tenant_id, client_id, metadata, state, revision) VALUES (?, '100001', 'historic-client', '{}', 'ready', 4)`, historicID).Error)
		detail, err := s.GetClient(ctx, &authv1.GetClientRequest{Id: historicID})
		require.NoError(t, err)
		require.Equal(t, historicID, detail.Id)
		require.EqualValues(t, 4, detail.Revision)
		var historical model.ClientRecord
		require.NoError(t, db.WithContext(ctx).First(&historical, historicID).Error)
		require.Nil(t, historical.CreateTime)
		require.Nil(t, historical.UpdateTime)
	})
}
