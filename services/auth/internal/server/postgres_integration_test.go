//go:build integration

package server

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	pkgcaptcha "github.com/go-blade/pkg/captcha"
	"github.com/go-blade/pkg/migration/testkit"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/auth/internal/mail"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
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
	t.Run("运行时开关与安全策略实库联动", func(t *testing.T) {
		verifyAuthRuntimeSettingsPostgreSQL(t, fixture(t))
	})
}

type pgSettingsRPCServer struct {
	settingsv1.UnimplementedSettingsServiceServer
	db *gorm.DB
}

func (p *pgSettingsRPCServer) GetRuntimeSetting(ctx context.Context, req *settingsv1.GetRuntimeSettingRequest) (*settingsv1.GetRuntimeSettingResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	if pkgrpc.HasUserIdentityMetadata(md) {
		return nil, status.Error(codes.Unauthenticated, "机器主体请求包含用户身份")
	}
	tid := tenant.FromTenant(ctx)
	for _, def := range authv1.SettingsDefinitions() {
		if def.Key != req.GetKey() {
			continue
		}
		var row struct {
			ParamValue  string `gorm:"column:param_value"`
			LockVersion int64  `gorm:"column:lock_version"`
		}
		err := p.db.WithContext(ctx).Raw(`
			SELECT param_value, lock_version
			FROM blade_param
			WHERE tenant_id = ? AND param_key = ? AND is_deleted = 0
			ORDER BY id DESC LIMIT 1
		`, tid, "settings."+def.Key).Take(&row).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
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
		if err != nil {
			return nil, status.Error(codes.Unavailable, err.Error())
		}
		return &settingsv1.GetRuntimeSettingResponse{
			Record: &settingsv1.SettingRecord{
				Key:       def.Key,
				ValueType: settings.TypeBool,
				Source:    settings.SourceExplicit,
				Version:   max(int64(1), row.LockVersion),
				Value:     &settingsv1.SettingRecord_BoolValue{BoolValue: strings.EqualFold(strings.TrimSpace(row.ParamValue), "true")},
			},
		}, nil
	}
	return nil, status.Errorf(codes.NotFound, "unknown setting key: %s", req.GetKey())
}

func (p *pgSettingsRPCServer) GetRuntimeAuthSecurityPolicy(ctx context.Context, _ *settingsv1.GetRuntimeAuthSecurityPolicyRequest) (*settingsv1.GetRuntimeAuthSecurityPolicyResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	if pkgrpc.HasUserIdentityMetadata(md) {
		return nil, status.Error(codes.Unauthenticated, "机器主体请求包含用户身份")
	}
	tid := tenant.FromTenant(ctx)
	var row struct {
		PayloadJSON string `gorm:"column:payload_json"`
		LockVersion int64  `gorm:"column:lock_version"`
	}
	err := p.db.WithContext(ctx).Raw(`
		SELECT payload_json::text AS payload_json, lock_version
		FROM blade_system_setting_doc
		WHERE tenant_id = ? AND group_key = 'auth_security' AND is_deleted = 0
		LIMIT 1
	`, tid).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return &settingsv1.GetRuntimeAuthSecurityPolicyResponse{
			MaxLoginAttempts:    5,
			LockDurationMinutes: 15,
			PasswordMinLength:   8,
			Version:             0,
		}, nil
	}
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	var doc struct {
		MaxLoginAttempts    int32 `json:"maxLoginAttempts"`
		LockDurationMinutes int32 `json:"lockDurationMinutes"`
		PasswordMinLength   int32 `json:"passwordMinLength"`
	}
	if uErr := json.Unmarshal([]byte(row.PayloadJSON), &doc); uErr != nil {
		return nil, status.Error(codes.DataLoss, uErr.Error())
	}
	return &settingsv1.GetRuntimeAuthSecurityPolicyResponse{
		MaxLoginAttempts:    doc.MaxLoginAttempts,
		LockDurationMinutes: doc.LockDurationMinutes,
		PasswordMinLength:   doc.PasswordMinLength,
		Version:             row.LockVersion,
	}, nil
}

func verifyAuthRuntimeSettingsPostgreSQL(t *testing.T, db *gorm.DB) {
	t.Helper()
	s, _, _, _, _, sink := authFixtureForDB(t, db)
	s.svcCtx.Config.Auth.BrowserSessionEnabled = true
	s.svcCtx.MailQueue = mail.NewDispatcher(sink)
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = s.svcCtx.MailQueue.Close(closeCtx)
	})

	// 通过真实 gRPC bufconn 连接读取 000033 迁移后的 PostgreSQL blade_param 与 blade_system_setting_doc
	lis := bufconn.Listen(1 << 20)
	t.Cleanup(func() { _ = lis.Close() })
	gs := pkgrpc.NewServer()
	settingsv1.RegisterSettingsServiceServer(gs, &pgSettingsRPCServer{db: db})
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)

	conn, err := pkgrpc.DialWithConfig(
		pkgrpc.ClientConfig{Target: "passthrough:///pg-settings", DisableBreaker: true, MaxRetries: 1},
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	s.UseSettingsClient(settingsv1.NewSettingsServiceClient(conn))

	ctx := tenant.WithTenant(t.Context(), tenant.DefaultTenantID)

	// 1. 000033 默认迁移后 000000 的 settings.auth.register.enabled = 'false'；
	// 即使存在历史 Config.Auth.RegisterEnabled=true 与 account.registerUser='true'，也必须严格拒绝并返回 48310。
	s.svcCtx.Config.Auth.RegisterEnabled = true
	require.NoError(t, db.Exec(`
		INSERT INTO blade_param (id, tenant_id, param_name, param_key, param_value, lock_version, status, is_deleted)
		VALUES (980001, '000000', '残留历史开关', 'account.registerUser', 'true', 0, 1, 0)
	`).Error)
	cfgOff, err := s.GetRegisterConfig(ctx, &authv1.GetRegisterConfigRequest{TenantId: tenant.DefaultTenantID})
	require.NoError(t, err)
	require.False(t, cfgOff.GetEnabled())
	_, err = s.CheckRegistration(ctx, &authv1.CheckRegistrationRequest{Field: "email", Value: "pg-reg@example.test", ClientIp: "192.0.2.30"})
	assertBizErrorCode(t, err, xerr.AuthRegisterDisabled)

	// 2. 开启 PostgreSQL 中的 settings.auth.register.enabled='true' 并写入 auth_security JSONB (3次 / 10分钟 / 12位密码)
	require.NoError(t, db.Exec(`
		UPDATE blade_param SET param_value = 'true', lock_version = 2
		WHERE tenant_id = '000000' AND param_key = 'settings.auth.register.enabled' AND is_deleted = 0
	`).Error)
	require.NoError(t, db.Exec(`
		INSERT INTO blade_system_setting_doc (id, group_key, payload_json, lock_version, tenant_id, status, is_deleted)
		VALUES (980002, 'auth_security', '{"maxLoginAttempts":3,"lockDurationMinutes":10,"passwordMinLength":12}'::jsonb, 1, '000000', 1, 0)
	`).Error)

	cfgOn, err := s.GetRegisterConfig(ctx, &authv1.GetRegisterConfigRequest{TenantId: tenant.DefaultTenantID})
	require.NoError(t, err)
	require.True(t, cfgOn.GetEnabled())
	require.EqualValues(t, 12, cfgOn.GetPasswordMinLength())

	// 注册流程：10 位密码被拒、12 位密码成功
	start := registrationStart(t, s, ctx, "", "pg-reg@example.test")
	_, err = s.Register(ctx, &authv1.RegisterRequest{
		Email: "pg-reg@example.test", EmailCode: sink.code, Transaction: start.Transaction,
		Password: "Short12345", ConfirmPassword: "Short12345",
	})
	assertBizErrorCode(t, err, xerr.RequestParamError)
	regResp, err := s.Register(ctx, &authv1.RegisterRequest{
		Email: "pg-reg@example.test", EmailCode: sink.code, Transaction: start.Transaction,
		Password: "LongPassword12", ConfirmPassword: "LongPassword12",
	})
	require.NoError(t, err)
	require.Equal(t, "pg-reg@example.test", regResp.GetAccount())

	// 建立保持登录会话
	session, err := s.LoginBrowserSession(ctx, &authv1.BrowserSessionLoginRequest{
		RememberLogin: true,
		Login:         &authv1.LoginRequest{TenantId: tenant.DefaultTenantID, Account: "pg-reg@example.test", Password: "LongPassword12"},
	})
	require.NoError(t, err)
	require.True(t, session.GetRemembered())

	// 3. 关闭找回密码与保持登录开关：新请求分别返回 48311 / 48312，既有会话仍可刷新和登出
	require.NoError(t, db.Exec(`
		INSERT INTO blade_param (id, tenant_id, param_name, param_key, param_value, lock_version, status, is_deleted) VALUES
			(980003, '000000', '找回密码开关', 'settings.auth.password_reset.enabled', 'false', 1, 1, 0),
			(980004, '000000', '保持登录开关', 'settings.auth.login.remember_enabled', 'false', 1, 1, 0)
	`).Error)
	_, err = s.SendPasswordResetCode(ctx, resetCaptcha(t, ctx, "pg-reg@example.test"))
	assertBizErrorCode(t, err, xerr.AuthPasswordResetDisabled)
	_, err = s.LoginBrowserSession(ctx, &authv1.BrowserSessionLoginRequest{
		RememberLogin: true,
		Login:         &authv1.LoginRequest{TenantId: tenant.DefaultTenantID, Account: "pg-reg@example.test", Password: "LongPassword12"},
	})
	assertBizErrorCode(t, err, xerr.AuthRememberLoginDisabled)

	rotated, err := s.RefreshBrowserSession(ctx, &authv1.BrowserSessionCredentialRequest{Credential: session.GetCredential()})
	require.NoError(t, err)
	logoutOut, err := s.LogoutBrowserSession(ctx, &authv1.BrowserSessionCredentialRequest{Credential: rotated.GetCredential()})
	require.NoError(t, err)
	require.True(t, logoutOut.GetRevoked())

	// 4. 动态防爆破（3 次 / 10 分钟）：连续 3 次错密触发锁定并反馈 3 次 / 10 分钟
	for i := 0; i < 2; i++ {
		_, lErr := s.Login(ctx, &authv1.LoginRequest{TenantId: tenant.DefaultTenantID, Account: "pg-reg@example.test", Password: "WrongPassword12"})
		assertBizErrorCode(t, lErr, xerr.PasswordError)
	}
	_, lockErr := s.Login(ctx, &authv1.LoginRequest{TenantId: tenant.DefaultTenantID, Account: "pg-reg@example.test", Password: "WrongPassword12"})
	assertBizErrorCode(t, lockErr, xerr.AccountLocked)
	require.Contains(t, lockErr.Error(), "3 次")
	require.Contains(t, lockErr.Error(), "10 分钟")
}
