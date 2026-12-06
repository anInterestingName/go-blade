// Package server 验证浏览器会话的固定期限、共享轮换与安全事件边界。
package server

import (
	"strings"
	"sync"
	"testing"
	"time"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	pkgcaptcha "github.com/go-blade/pkg/captcha"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/auth/internal/logic"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

// TestBrowserSessionJointAuthenticationAndRecovery 验证邮箱完整认证后才建会话，恢复身份立即阻止后续刷新。
func TestBrowserSessionJointAuthenticationAndRecovery(t *testing.T) {
	s, ctx, sink := jointFixture(t)
	require.NoError(t, s.svcCtx.DB.AutoMigrate(&model.Tenant{}, &model.BrowserSession{}, &model.ConsumedSessionCredential{}))
	require.NoError(t, s.svcCtx.DB.Create(&model.Tenant{ID: 1, TenantID: "100001", Status: 1}).Error)
	s.svcCtx.Config.Auth.BrowserSessionEnabled = true
	flow := beginJoint(t, s, ctx, "login", "alice", "", "")
	r := &authv1.BrowserSessionLoginRequest{RememberLogin: true, Login: &authv1.LoginRequest{TenantId: "100001", Account: "alice", Password: "safe-password", Transaction: flow.Transaction, EmailCode: "wrong"}}
	out, err := s.LoginBrowserSession(ctx, r)
	require.Nil(t, out)
	require.Error(t, err)
	r.Login.EmailCode = sink.code
	out, err = s.LoginBrowserSession(ctx, r)
	require.NoError(t, err)
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).Create(&model.Role{ID: 20, TenantID: "100001", RoleAlias: "live-role", RoleName: "当前角色"}).Error)
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).Model(&model.User{}).Where("id=1").UpdateColumn("role_id", "20").Error)
	rotated, err := s.RefreshBrowserSession(ctx, &authv1.BrowserSessionCredentialRequest{Credential: out.Credential})
	require.NoError(t, err)
	claims, err := s.svcCtx.JWTHandler.ParseToken(rotated.AccessToken)
	require.NoError(t, err)
	require.Equal(t, "live-role", claims.RoleName)
	_, err = logic.NewEmailLogic(s.svcCtx).RecoverEmailOffline(ctx, 1, "RL-SESSION-RECOVERY-20261117")
	require.NoError(t, err)
	_, err = s.RefreshBrowserSession(ctx, &authv1.BrowserSessionCredentialRequest{Credential: rotated.Credential})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
}

func browserFixture(t *testing.T) (*AuthServer, *time.Time) {
	t.Helper()
	s, db, _, _, _, _ := authFixture(t)
	require.NoError(t, db.AutoMigrate(&model.Tenant{}, &model.BrowserSession{}, &model.ConsumedSessionCredential{}))
	require.NoError(t, db.Create(&model.Tenant{ID: 1, TenantID: "100001", Status: 1}).Error)
	s.svcCtx.Config.Auth.BrowserSessionEnabled = true
	s.svcCtx.Config.Auth.LegacyUserIdentity = true
	now := time.Now().Truncate(time.Second)
	s.svcCtx.SessionClock = func() time.Time { return now }
	return s, &now
}

func browserLogin(t *testing.T, s *AuthServer, remember bool) *authv1.BrowserSessionResponse {
	t.Helper()
	ctx := tenant.WithTenant(t.Context(), "100001")
	captcha, err := pkgcaptcha.GenerateCaptcha(ctx, time.Minute)
	require.NoError(t, err)
	out, err := s.LoginBrowserSession(ctx, &authv1.BrowserSessionLoginRequest{RememberLogin: remember, Login: &authv1.LoginRequest{TenantId: "100001", Account: "alice", Password: "safe-password", CaptchaKey: captcha.Key, CaptchaCode: captcha.Code}})
	require.NoError(t, err)
	return out
}

// TestBrowserSessionAbsoluteDeadline 验证末秒签发、绝对期限不顺延和旧刷新入口隔离。
func TestBrowserSessionAbsoluteDeadline(t *testing.T) {
	for _, remember := range []bool{false, true} {
		t.Run(map[bool]string{false: "ordinary", true: "remembered"}[remember], func(t *testing.T) {
			s, now := browserFixture(t)
			start := *now
			login := browserLogin(t, s, remember)
			ttl := 24 * time.Hour
			if remember {
				ttl = 30 * 24 * time.Hour
			}
			require.Equal(t, start.Add(ttl).Unix(), login.AbsoluteExpiresAt)
			require.EqualValues(t, 900, login.ExpiresIn)
			claims, err := s.svcCtx.JWTHandler.ParseToken(login.AccessToken)
			require.NoError(t, err)
			require.Equal(t, login.SessionId, claims.SessionID)
			require.Equal(t, login.AbsoluteExpiresAt, claims.SessionExpiresAt)
			_, err = s.RefreshToken(t.Context(), &authv1.RefreshTokenRequest{RefreshToken: login.AccessToken})
			require.Error(t, err)
			_, err = s.RefreshToken(t.Context(), &authv1.RefreshTokenRequest{RefreshToken: login.Credential})
			require.Error(t, err)
			*now = start.Add(ttl - time.Second)
			// 请求头不能改变会话绑定的租户。
			last, err := s.RefreshBrowserSession(tenant.WithTenant(t.Context(), "other"), &authv1.BrowserSessionCredentialRequest{Credential: login.Credential})
			require.NoError(t, err)
			require.Equal(t, "100001", last.TenantId)
			require.Equal(t, login.AbsoluteExpiresAt, last.AbsoluteExpiresAt)
			require.EqualValues(t, 1, last.ExpiresIn)
			*now = start.Add(ttl)
			out, err := s.RefreshBrowserSession(t.Context(), &authv1.BrowserSessionCredentialRequest{Credential: last.Credential})
			require.Nil(t, out)
			require.Equal(t, codes.Unauthenticated, status.Code(err))
		})
	}
}

// TestBrowserSessionReplayAndUnknownVerifier 验证随机错误不撤销、旧摘要重放撤销当前后继授权。
func TestBrowserSessionReplayAndUnknownVerifier(t *testing.T) {
	s, _ := browserFixture(t)
	login := browserLogin(t, s, true)
	_, err := s.RefreshBrowserSession(t.Context(), &authv1.BrowserSessionCredentialRequest{Credential: login.SessionId + "." + strings.Repeat("0", 64)})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	rotated, err := s.RefreshBrowserSession(t.Context(), &authv1.BrowserSessionCredentialRequest{Credential: login.Credential})
	require.NoError(t, err)
	require.NotEqual(t, login.Credential, rotated.Credential)
	_, err = s.RefreshBrowserSession(t.Context(), &authv1.BrowserSessionCredentialRequest{Credential: login.Credential})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	_, err = s.RefreshBrowserSession(t.Context(), &authv1.BrowserSessionCredentialRequest{Credential: rotated.Credential})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
}

// TestBrowserSessionTwoInstances 验证两个独立服务上下文只有一次成功轮换，并发重放撤销族。
func TestBrowserSessionTwoInstances(t *testing.T) {
	s, _ := browserFixture(t)
	login := browserLogin(t, s, true)
	local := *s.svcCtx
	var err error
	local.JWTHandler, err = jwt.NewJWTHandler(strings.Repeat("x", 32), time.Hour, time.Hour, "blade")
	require.NoError(t, err)
	other := NewAuthServer(&local)
	var wg sync.WaitGroup
	results := make(chan *authv1.BrowserSessionResponse, 2)
	failures := make(chan error, 2)
	for _, instance := range []*AuthServer{s, other} {
		wg.Go(func() {
			out, err := instance.RefreshBrowserSession(t.Context(), &authv1.BrowserSessionCredentialRequest{Credential: login.Credential})
			if err != nil {
				failures <- err
			} else {
				results <- out
			}
		})
	}
	wg.Wait()
	require.Len(t, results, 1)
	require.Len(t, failures, 1)
	require.Equal(t, codes.Unauthenticated, status.Code(<-failures))
	_, err = s.RefreshBrowserSession(t.Context(), &authv1.BrowserSessionCredentialRequest{Credential: (<-results).Credential})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
}

// TestBrowserSessionSafetyChanges 验证密码、身份、账号、租户与认证策略变化均拒绝后续刷新。
func TestBrowserSessionSafetyChanges(t *testing.T) {
	for _, change := range []string{"password", "revision", "email", "frozen", "deleted", "tenant", "tenant-revision", "policy", "strict"} {
		t.Run(change, func(t *testing.T) {
			s, _ := browserFixture(t)
			login := browserLogin(t, s, true)
			db := s.svcCtx.DB.WithContext(tenant.WithTenant(t.Context(), "100001"))
			var err error
			switch change {
			case "password":
				err = db.Model(&model.User{}).Where("id=1").UpdateColumn("password", "changed").Error
			case "revision":
				err = db.Model(&model.User{}).Where("id=1").UpdateColumn("security_revision", gorm.Expr("security_revision + 1")).Error
			case "email":
				err = db.Model(&model.User{}).Where("id=1").UpdateColumn("email_revision", 1).Error
			case "frozen":
				err = db.Model(&model.User{}).Where("id=1").UpdateColumn("status", 2).Error
			case "deleted":
				err = db.Model(&model.User{}).Where("id=1").UpdateColumn("is_deleted", 1).Error
			case "tenant":
				err = db.Model(&model.Tenant{}).Where("id=1").UpdateColumn("status", 2).Error
			case "tenant-revision":
				err = db.Model(&model.Tenant{}).Where("id=1").UpdateColumn("security_revision", 1).Error
			case "policy":
				s.svcCtx.Config.Auth.BrowserSessionPolicyVersion = 2
			case "strict":
				s.svcCtx.Config.Auth.PasswordEmailRequired = true
			}
			require.NoError(t, err)
			out, err := s.RefreshBrowserSession(t.Context(), &authv1.BrowserSessionCredentialRequest{Credential: login.Credential})
			require.Nil(t, out)
			require.Equal(t, codes.Unauthenticated, status.Code(err))
		})
	}
}

// TestBrowserSessionLogoutAndDatabaseFailure 验证退出不依赖访问令牌，事务失败不返回新授权且旧凭据未被消费。
func TestBrowserSessionLogoutAndDatabaseFailure(t *testing.T) {
	s, _ := browserFixture(t)
	login := browserLogin(t, s, true)
	// 删除消费表模拟权威写入失败，不能仅返回已生成的访问令牌。
	require.NoError(t, s.svcCtx.DB.Migrator().DropTable(&model.ConsumedSessionCredential{}))
	out, err := s.RefreshBrowserSession(t.Context(), &authv1.BrowserSessionCredentialRequest{Credential: login.Credential})
	require.Nil(t, out)
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.NoError(t, s.svcCtx.DB.AutoMigrate(&model.ConsumedSessionCredential{}))
	rotated, err := s.RefreshBrowserSession(t.Context(), &authv1.BrowserSessionCredentialRequest{Credential: login.Credential})
	require.NoError(t, err)
	logout, err := s.LogoutBrowserSession(t.Context(), &authv1.BrowserSessionCredentialRequest{Credential: rotated.Credential, AccessToken: "expired"})
	require.NoError(t, err)
	require.True(t, logout.Revoked)
	_, err = s.RefreshBrowserSession(t.Context(), &authv1.BrowserSessionCredentialRequest{Credential: rotated.Credential})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
}
