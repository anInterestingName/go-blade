// Package server 验证所有签发入口共享邮箱联合认证规则。
package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	"github.com/go-blade/pkg/jwt"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/auth/internal/handler"
	"github.com/go-blade/services/auth/internal/hydra"
	"github.com/go-blade/services/auth/internal/logic"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/status"
)

func jointFixture(t *testing.T) (*AuthServer, context.Context, *inbox) {
	t.Helper()
	s, db, ctx, _, _, sink := authFixture(t)
	require.NoError(t, db.AutoMigrate(&model.EmailFlow{}, &model.EmailRecovery{}))
	return enableJointFixture(t, s, ctx, sink)
}

func enableJointFixture(t *testing.T, s *AuthServer, ctx context.Context, sink *inbox) (*AuthServer, context.Context, *inbox) {
	t.Helper()
	s.svcCtx.Config.Auth.PasswordEmailRequired = true
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).Create(&model.EmailBinding{ID: 10, TenantID: "100001", UserID: 1, Email: "login@example.test", ProfileRevision: 0}).Error)
	return s, tenant.WithTenant(t.Context(), "100001"), sink
}

func beginJoint(t *testing.T, s *AuthServer, ctx context.Context, purpose, account, email, challenge string) *authv1.EmailCodeResponse {
	t.Helper()
	captcha, err := pkgredis.GenerateCaptcha(ctx, time.Minute)
	require.NoError(t, err)
	out, err := s.SendEmailCode(ctx, &authv1.SendEmailCodeRequest{Purpose: purpose, Account: account, Email: email, Password: "safe-password", CaptchaKey: captcha.Key, CaptchaCode: captcha.Code, ClientIp: "192.0.2.1", LoginChallenge: challenge})
	require.NoError(t, err)
	require.True(t, out.Accepted)
	require.Len(t, out.Transaction, 64)
	return out
}

func denyJoint(t *testing.T, s *AuthServer, ctx context.Context, account, email string) {
	t.Helper()
	captcha, err := pkgredis.GenerateCaptcha(ctx, time.Minute)
	require.NoError(t, err)
	out, err := s.SendEmailCode(ctx, &authv1.SendEmailCodeRequest{Purpose: "enroll", Account: account, Email: email, Password: "safe-password", CaptchaKey: captcha.Key, CaptchaCode: captcha.Code, ClientIp: "192.0.2.1"})
	require.Error(t, err)
	require.Nil(t, out)
}

// TestPasswordEmailRequired_LoginImmediatelyAfterEnrollment 验证首次绑定成功后可以立即获取一个新的登录码。
func TestPasswordEmailRequired_LoginImmediatelyAfterEnrollment(t *testing.T) {
	s, ctx, sink := jointFixture(t)
	db := s.svcCtx.DB.WithContext(ctx)
	require.NoError(t, db.Where("user_id = ?", 1).Delete(&model.EmailBinding{}).Error)
	start := beginJoint(t, s, ctx, "enroll", "alice", "login@example.test", "")
	verify := &authv1.VerifyEmailCodeRequest{
		Purpose: "enroll", Account: "alice", Password: "safe-password", Transaction: start.Transaction, Code: sink.code,
	}
	_, err := s.VerifyEmailCode(ctx, verify)
	require.NoError(t, err)
	var attemptWindows []model.EmailRate
	require.NoError(t, db.Order("expires_at").Find(&attemptWindows).Error)
	require.Len(t, attemptWindows, 2, "绑定完成后保留 IP 与租户的请求计数")
	for _, window := range attemptWindows {
		require.EqualValues(t, 1, window.Count)
	}
	sink.code = ""
	login := beginJoint(t, s, ctx, "login", "alice", "", "")
	require.Equal(t, "verify", login.NextAction)
	require.NotEqual(t, start.Transaction, login.Transaction)
	require.EqualValues(t, 60, login.RetryAfterSeconds)
	require.Len(t, sink.code, 6)
	_, err = s.VerifyEmailCode(ctx, verify)
	require.Error(t, err, "已消费的绑定码不能再次释放登录发送窗口")
	captcha, err := pkgredis.GenerateCaptcha(ctx, time.Minute)
	require.NoError(t, err)
	out, err := s.SendEmailCode(ctx, &authv1.SendEmailCodeRequest{
		Purpose: "login", Account: "login@example.test", Password: "safe-password", CaptchaKey: captcha.Key, CaptchaCode: captcha.Code, ClientIp: "192.0.2.1",
	})
	require.Error(t, err)
	recorder := httptest.NewRecorder()
	response.ResultResponse(ctx, recorder, out, err)
	var result response.Response[any]
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &result))
	require.Equal(t, http.StatusTooManyRequests, result.Code)
	require.False(t, result.Success)
	require.Equal(t, "验证码发送过于频繁，请稍后重试", result.Msg)
	authenticated, err := s.Login(ctx, &authv1.LoginRequest{
		Account: "alice", Password: "safe-password", Transaction: login.Transaction, EmailCode: sink.code,
	})
	require.NoError(t, err)
	require.NotEmpty(t, authenticated.GetTokenResult().GetAccessToken())
}

// TestPasswordEmailRequired_ConcurrentLoginAfterEnrollment 验证绑定完成后的并发登录请求共享一个发送额度。
func TestPasswordEmailRequired_ConcurrentLoginAfterEnrollment(t *testing.T) {
	s, ctx, sink := jointFixture(t)
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).Where("user_id = ?", 1).Delete(&model.EmailBinding{}).Error)
	enrollment := beginJoint(t, s, ctx, "enroll", "alice", "login@example.test", "")
	_, err := s.VerifyEmailCode(ctx, &authv1.VerifyEmailCodeRequest{
		Purpose: "enroll", Account: "alice", Password: "safe-password", Transaction: enrollment.Transaction, Code: sink.code,
	})
	require.NoError(t, err)

	requests := make([]*authv1.SendEmailCodeRequest, 0, 2)
	for _, account := range []string{"alice", "login@example.test"} {
		captcha, err := pkgredis.GenerateCaptcha(ctx, time.Minute)
		require.NoError(t, err)
		requests = append(requests, &authv1.SendEmailCodeRequest{
			Purpose: "login", Account: account, Password: "safe-password", CaptchaKey: captcha.Key, CaptchaCode: captcha.Code, ClientIp: "192.0.2.1",
		})
	}
	var wg sync.WaitGroup
	results := make([]error, len(requests))
	for i, req := range requests {
		wg.Go(func() {
			_, results[i] = s.SendEmailCode(ctx, req)
		})
	}
	wg.Wait()
	accepted := 0
	for _, err := range results {
		if err == nil {
			accepted++
			continue
		}
		code, _, ok := xerr.ParseGrpcBizError(status.Convert(err).Message())
		require.True(t, ok)
		require.Equal(t, xerr.TooManyRequests, code)
	}
	require.Equal(t, 1, accepted)
}

// TestPasswordEmailRequired_EnrollmentPreservesNewerSendWindow 验证较早的绑定码不会清除同一邮箱较新的发送窗口。
func TestPasswordEmailRequired_EnrollmentPreservesNewerSendWindow(t *testing.T) {
	s, ctx, sink := jointFixture(t)
	db := s.svcCtx.DB.WithContext(ctx)
	require.NoError(t, db.Where("user_id = ?", 1).Delete(&model.EmailBinding{}).Error)
	password, err := model.HashPassword("safe-password")
	require.NoError(t, err)
	require.NoError(t, db.Create(&model.User{ID: 2, TenantID: "100001", Account: "bob", Password: password, Status: 1}).Error)
	start := beginJoint(t, s, ctx, "enroll", "alice", "login@example.test", "")
	aliceCode := sink.code

	// 模拟首封绑定邮件发出超过一分钟且验证码仍有效，此后同一邮箱收到了另一封绑定邮件。
	var window model.EmailRate
	require.NoError(t, db.Order("expires_at").First(&window).Error)
	require.NoError(t, db.Model(&window).UpdateColumn("expires_at", window.ExpiresAt-61).Error)
	var pending model.EmailFlow
	require.NoError(t, db.Where("user_id = ? AND purpose = ?", 1, "enroll").First(&pending).Error)
	require.NoError(t, db.Model(&pending).UpdateColumn("expires_at", pending.ExpiresAt-61).Error)
	beginJoint(t, s, ctx, "enroll", "bob", "login@example.test", "")

	_, err = s.VerifyEmailCode(ctx, &authv1.VerifyEmailCodeRequest{
		Purpose: "enroll", Account: "alice", Password: "safe-password", Transaction: start.Transaction, Code: aliceCode,
	})
	require.NoError(t, err)
	captcha, err := pkgredis.GenerateCaptcha(ctx, time.Minute)
	require.NoError(t, err)
	out, err := s.SendEmailCode(ctx, &authv1.SendEmailCodeRequest{
		Purpose: "login", Account: "alice", Password: "safe-password", CaptchaKey: captcha.Key, CaptchaCode: captcha.Code, ClientIp: "192.0.2.1",
	})
	require.Error(t, err)
	require.Nil(t, out)
	code, _, ok := xerr.ParseGrpcBizError(status.Convert(err).Message())
	require.True(t, ok)
	require.Equal(t, xerr.TooManyRequests, code)
}

// TestPasswordEmailRequired_UnboundLoginGuidance 验证密码已核验的未绑定用户得到首次绑定引导。
func TestPasswordEmailRequired_UnboundLoginGuidance(t *testing.T) {
	s, ctx, sink := jointFixture(t)
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).Where("user_id = ?", 1).Delete(&model.EmailBinding{}).Error)
	captcha, err := pkgredis.GenerateCaptcha(ctx, time.Minute)
	require.NoError(t, err)
	out, err := s.SendEmailCode(ctx, &authv1.SendEmailCodeRequest{
		Purpose: "login", Account: "alice", Password: "safe-password", CaptchaKey: captcha.Key, CaptchaCode: captcha.Code, ClientIp: "192.0.2.1",
	})
	require.NoError(t, err)
	require.Equal(t, "enroll", out.NextAction, "未绑定用户不能进入等待登录邮件的状态")
	require.Empty(t, out.Transaction)
	require.Empty(t, sink.code)
	var count int64
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).Model(&model.EmailFlow{}).Count(&count).Error)
	require.Zero(t, count)
	// 引导后的首次绑定可立即请求目标邮箱码，实际收件地址继续共享原有发送频控。
	captcha, err = pkgredis.GenerateCaptcha(ctx, time.Minute)
	require.NoError(t, err)
	out, err = s.SendEmailCode(ctx, &authv1.SendEmailCodeRequest{
		Purpose: "enroll", Account: "alice", Password: "safe-password", Email: "first@example.test", CaptchaKey: captcha.Key, CaptchaCode: captcha.Code, ClientIp: "192.0.2.1",
	})
	require.NoError(t, err)
	require.Equal(t, "verify_target", out.NextAction)
	require.Len(t, out.Transaction, 64)
	require.Len(t, sink.code, 6)
}

// TestPasswordEmailRequired_GuidanceRequiresPassword 验证首次绑定引导以正确密码和有效恢复资格为前提。
func TestPasswordEmailRequired_GuidanceRequiresPassword(t *testing.T) {
	for _, scenario := range []string{"unknown-account", "wrong-password", "expired-recovery"} {
		t.Run(scenario, func(t *testing.T) {
			s, ctx, sink := jointFixture(t)
			require.NoError(t, s.svcCtx.DB.WithContext(ctx).Where("user_id = ?", 1).Delete(&model.EmailBinding{}).Error)
			account, password := "alice", "safe-password"
			switch scenario {
			case "unknown-account":
				account = "unknown"
			case "wrong-password":
				password = "incorrect"
			case "expired-recovery":
				require.NoError(t, s.svcCtx.DB.WithContext(ctx).Model(&model.User{}).Where("id = ?", 1).UpdateColumn("email_revision", 1).Error)
			}
			captcha, err := pkgredis.GenerateCaptcha(ctx, time.Minute)
			require.NoError(t, err)
			out, err := s.SendEmailCode(ctx, &authv1.SendEmailCodeRequest{Purpose: "login", Account: account, Password: password, CaptchaKey: captcha.Key, CaptchaCode: captcha.Code, ClientIp: "192.0.2.1"})
			require.Error(t, err)
			require.Nil(t, out)
			if scenario != "expired-recovery" {
				code, message, ok := xerr.ParseGrpcBizError(status.Convert(err).Message())
				require.True(t, ok)
				require.Equal(t, xerr.PasswordError, code)
				require.Equal(t, "账号或密码错误，请重新输入", message)
			}
			require.Empty(t, sink.code)
		})
	}
}

// TestPasswordEmailRequired_AllEntrypointsAndSingleUse 验证旧因素不能绕过且跨副本仅一次成功。
func TestPasswordEmailRequired_AllEntrypointsAndSingleUse(t *testing.T) {
	s, ctx, sink := jointFixture(t)
	for _, account := range []string{"alice", "LOGIN@example.test"} {
		t.Run(account, func(t *testing.T) {
			resetEmailRate(t, s.svcCtx.DB)
			out := beginJoint(t, s, ctx, "login", account, "", "")
			code := sink.code
			_, err := s.Login(ctx, &authv1.LoginRequest{Account: account, Password: "safe-password"})
			require.Error(t, err, "密码单因素不能登录")
			_, err = s.VerifyEmailCode(ctx, &authv1.VerifyEmailCodeRequest{Purpose: "login", Email: "login@example.test", Code: code})
			require.Error(t, err, "旧邮箱免密码接口不能绕过")
			_, err = s.Login(ctx, &authv1.LoginRequest{Account: account, Password: "incorrect", Transaction: out.Transaction, EmailCode: code})
			require.Error(t, err)
			var success atomic.Int32
			var wg sync.WaitGroup
			for range 8 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					other := NewAuthServer(s.svcCtx)
					result, err := other.Login(ctx, &authv1.LoginRequest{Account: account, Password: "safe-password", Transaction: out.Transaction, EmailCode: code})
					if err == nil && result.TokenResult.AccessToken != "" {
						success.Add(1)
					}
				}()
			}
			wg.Wait()
			require.EqualValues(t, 1, success.Load())
		})
	}
}

// TestPasswordEmailRequired_Invalidation 验证修改、错误上限、用途及租户隔离。
func TestPasswordEmailRequired_Invalidation(t *testing.T) {
	for _, scenario := range []string{"password", "revision", "frozen", "deleted", "expired", "attempts", "tenant", "resend", "wrong-user", "purpose"} {
		t.Run(scenario, func(t *testing.T) {
			s, ctx, sink := jointFixture(t)
			out := beginJoint(t, s, ctx, "login", "alice", "", "")
			code := sink.code
			db := s.svcCtx.DB.WithContext(ctx)
			switch scenario {
			case "password":
				hash, err := model.HashPassword("another-password")
				require.NoError(t, err)
				require.NoError(t, db.Model(&model.User{}).Where("id=1").UpdateColumn("password", hash).Error)
			case "revision":
				require.NoError(t, db.Model(&model.User{}).Where("id=1").UpdateColumn("email_revision", 1).Error)
			case "frozen":
				require.NoError(t, db.Model(&model.User{}).Where("id=1").UpdateColumn("status", 2).Error)
			case "deleted":
				require.NoError(t, db.Model(&model.User{}).Where("id=1").UpdateColumn("is_deleted", 1).Error)
			case "expired":
				require.NoError(t, db.Model(&model.EmailFlow{}).Where("1=1").UpdateColumn("expires_at", time.Now().Unix()-1).Error)
			case "attempts":
				for range 5 {
					_, err := s.Login(ctx, &authv1.LoginRequest{Account: "alice", Password: "safe-password", Transaction: out.Transaction, EmailCode: "xxxxxx"})
					require.Error(t, err)
				}
				wrong := "000000"
				if code == wrong {
					wrong = "999999"
				}
				for range 5 {
					_, err := s.Login(ctx, &authv1.LoginRequest{Account: "alice", Password: "safe-password", Transaction: out.Transaction, EmailCode: wrong})
					require.Error(t, err)
				}
			case "tenant":
				ctx = tenant.WithTenant(ctx, "100002")
			case "resend":
				resetEmailRate(t, s.svcCtx.DB)
				beginJoint(t, s, ctx, "login", "alice", "", "")
			case "wrong-user":
				require.NoError(t, db.Create(&model.User{ID: 2, TenantID: "100001", Account: "bob", Status: 1, Password: strings.Repeat("x", 60)}).Error)
			case "purpose":
				_, err := s.VerifyEmailCode(ctx, &authv1.VerifyEmailCodeRequest{Purpose: "enroll", Account: "alice", Password: "safe-password", Transaction: out.Transaction, Code: code})
				require.Error(t, err)
				return
			}
			account := "alice"
			if scenario == "wrong-user" {
				account = "bob"
			}
			_, err := s.Login(ctx, &authv1.LoginRequest{Account: account, Password: "safe-password", Transaction: out.Transaction, EmailCode: code})
			require.Error(t, err)
		})
	}
}

// TestPasswordEmailRequired_EnrollmentAndTwoStageChange 验证受限补绑不签发令牌及双邮箱改绑。
func TestPasswordEmailRequired_EnrollmentAndTwoStageChange(t *testing.T) {
	s, ctx, sink := jointFixture(t)
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).Where("user_id=1").Delete(&model.EmailBinding{}).Error)
	out := beginJoint(t, s, ctx, "enroll", "alice", "first@example.test", "")
	verified, err := s.VerifyEmailCode(ctx, &authv1.VerifyEmailCodeRequest{Purpose: "enroll", Account: "alice", Password: "safe-password", Transaction: out.Transaction, Code: sink.code})
	require.NoError(t, err)
	require.Nil(t, verified.TokenResult)
	resetEmailRate(t, s.svcCtx.DB)
	denyJoint(t, s, ctx, "alice", "takeover@example.test")
	actor := jwt.WithClaims(ctx, &jwt.BladeClaims{UserID: 1, TenantID: "100001"})
	resetEmailRate(t, s.svcCtx.DB)
	out = beginJoint(t, s, actor, "bind", "", "second@example.test", "")
	require.Equal(t, "verify_original", out.NextAction)
	firstCode := sink.code
	verified, err = s.VerifyEmailCode(actor, &authv1.VerifyEmailCodeRequest{Purpose: "bind", Password: "safe-password", Transaction: out.Transaction, Code: firstCode})
	require.NoError(t, err)
	require.Equal(t, "verify_target", verified.NextAction)
	b, err := s.GetEmailBinding(actor, nil)
	require.NoError(t, err)
	require.Equal(t, "first@example.test", b.Email)
	_, err = s.VerifyEmailCode(actor, &authv1.VerifyEmailCodeRequest{Purpose: "bind", Password: "safe-password", Transaction: verified.Transaction, Code: sink.code})
	require.NoError(t, err)
	b, err = s.GetEmailBinding(actor, nil)
	require.NoError(t, err)
	require.Equal(t, "second@example.test", b.Email)
	_, err = s.RemoveEmailBinding(actor, &authv1.RemoveEmailBindingRequest{Password: "safe-password"})
	require.Error(t, err)
}

type jointHydra struct {
	hydra.AdminClient
	accepted int
}

func (h *jointHydra) GetLoginRequest(ctx context.Context, challenge string) (*hydra.LoginRequest, error) {
	return &hydra.LoginRequest{Challenge: challenge, Skip: true, Subject: "100001:1"}, nil
}
func (h *jointHydra) AcceptLoginRequest(ctx context.Context, challenge string, body hydra.AcceptLoginBody) (*hydra.RedirectResponse, error) {
	h.accepted++
	return &hydra.RedirectResponse{RedirectTo: "https://issuer.example.test/next"}, nil
}

// TestPasswordEmailRequired_HydraChallengeIsolation 验证旧记住会话与跨挑战事务不能绕过联合认证。
func TestPasswordEmailRequired_HydraChallengeIsolation(t *testing.T) {
	s, ctx, sink := jointFixture(t)
	backend := &jointHydra{}
	s.svcCtx.HydraClient = backend
	challenge, err := s.GetLoginChallenge(ctx, &authv1.GetLoginChallengeRequest{LoginChallenge: "challenge-one"})
	require.NoError(t, err)
	require.False(t, challenge.Skip)
	require.Zero(t, backend.accepted)
	out := beginJoint(t, s, ctx, "login", "alice", "", "challenge-one")
	code := sink.code
	_, err = s.Login(ctx, &authv1.LoginRequest{Account: "alice", Password: "safe-password", Transaction: out.Transaction, EmailCode: code})
	require.Error(t, err)
	_, err = s.AcceptLoginChallenge(ctx, &authv1.AcceptLoginChallengeRequest{LoginChallenge: "challenge-two", Account: "alice", Password: "safe-password", Transaction: out.Transaction, EmailCode: code})
	require.Error(t, err)
	_, err = s.AcceptLoginChallenge(ctx, &authv1.AcceptLoginChallengeRequest{LoginChallenge: "challenge-one", Account: "alice", Password: "safe-password"})
	require.Error(t, err)
	_, err = s.AcceptLoginChallenge(ctx, &authv1.AcceptLoginChallengeRequest{LoginChallenge: "challenge-one", Account: "alice", Password: "safe-password", Transaction: out.Transaction, EmailCode: code})
	require.NoError(t, err)
	require.Equal(t, 1, backend.accepted)
	_, err = s.AcceptLoginChallenge(ctx, &authv1.AcceptLoginChallengeRequest{LoginChallenge: "challenge-one", Account: "alice", Password: "safe-password", Transaction: out.Transaction, EmailCode: code})
	require.Error(t, err)
}

// TestEmailReadinessAndDeliveryFailure 验证公开开关与实际配置一致且投递失败删除事务。
func TestEmailReadinessAndDeliveryFailure(t *testing.T) {
	s, ctx, sink := jointFixture(t)
	s.svcCtx.Config.Email.HMACSecret = "short"
	cfg, err := s.GetEmailLoginConfig(ctx, nil)
	require.NoError(t, err)
	require.False(t, cfg.Enabled)
	require.True(t, cfg.PasswordEmailRequired)
	_, err = s.Login(ctx, &authv1.LoginRequest{Account: "alice", Password: "safe-password"})
	require.Error(t, err, "配置故障时不允许回退为密码登录")
	s.svcCtx.Config.Email.HMACSecret = strings.Repeat("h", 32)
	sink.fail = true
	captcha, err := pkgredis.GenerateCaptcha(ctx, time.Minute)
	require.NoError(t, err)
	out, err := s.SendEmailCode(ctx, &authv1.SendEmailCodeRequest{Purpose: "login", Account: "alice", Password: "safe-password", CaptchaKey: captcha.Key, CaptchaCode: captcha.Code, ClientIp: "192.0.2.1"})
	require.Error(t, err)
	require.Nil(t, out)
	var pending int64
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).Model(&model.EmailFlow{}).Count(&pending).Error)
	require.Zero(t, pending)
}

// TestEmailRecovery_AuthorizationExpiryAndAudit 验证恢复授权主体、限时、原凭据失效及不可变审计。
func TestEmailRecovery_AuthorizationExpiryAndAudit(t *testing.T) {
	s, ctx, sink := jointFixture(t)
	actor := jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 1})
	backend := s.svcCtx.SystemClient.(*actorClient)
	password, err := model.HashPassword("safe-password")
	require.NoError(t, err)
	db := s.svcCtx.DB.WithContext(ctx)
	require.NoError(t, db.Create(&model.User{ID: 2, TenantID: "100001", Account: "bob", Password: password, Status: 1}).Error)
	require.NoError(t, db.Create(&model.EmailBinding{ID: 12, TenantID: "100001", UserID: 2, Email: "old@example.test"}).Error)
	req := &authv1.RecoverEmailRequest{UserId: 2, Password: "safe-password", Reference: "HELP-2026-001"}
	_, err = s.RecoverEmail(ctx, req)
	require.Error(t, err)
	_, err = s.RecoverEmail(actor, req)
	require.Error(t, err, "普通用户不能恢复他人身份")
	backend.roles = []string{"administrator"}
	require.NoError(t, db.Create(&model.Role{ID: 30, TenantID: "100001", RoleAlias: "Administrator"}).Error)
	require.NoError(t, db.Model(&model.User{}).Where("id=2").UpdateColumn("role_id", "30").Error)
	_, err = s.RecoverEmail(actor, req)
	require.Error(t, err, "管理员目标必须线下恢复")
	require.NoError(t, db.Model(&model.User{}).Where("id=2").UpdateColumn("role_id", "").Error)
	_, err = s.RecoverEmail(actor, &authv1.RecoverEmailRequest{UserId: 1, Password: "safe-password", Reference: req.Reference})
	require.Error(t, err)
	_, err = s.RecoverEmail(actor, &authv1.RecoverEmailRequest{UserId: 2, Password: "wrong", Reference: req.Reference})
	require.Error(t, err)
	grant, err := s.RecoverEmail(actor, req)
	require.NoError(t, err)
	require.InDelta(t, time.Now().Add(15*time.Minute).Unix(), grant.ExpiresAt, 5)
	var audit model.EmailRecovery
	require.NoError(t, db.Where("user_id=2").First(&audit).Error)
	require.EqualValues(t, 1, audit.ActorID)
	require.Equal(t, req.Reference, audit.Reference)
	require.NoError(t, db.Model(&model.User{}).Where("id=2").UpdateColumn("role_id", "30").Error)
	denyJoint(t, s, ctx, "bob", "new@example.test")
	require.NoError(t, db.Model(&model.User{}).Where("id=2").UpdateColumn("role_id", "").Error)
	resetEmailRate(t, s.svcCtx.DB)
	out := beginJoint(t, s, ctx, "enroll", "bob", "new@example.test", "")
	_, err = s.VerifyEmailCode(ctx, &authv1.VerifyEmailCodeRequest{Purpose: "enroll", Account: "bob", Password: "safe-password", Transaction: out.Transaction, Code: sink.code})
	require.NoError(t, err)
	resetEmailRate(t, s.svcCtx.DB)
	denyJoint(t, s, ctx, "bob", "takeover@example.test")
	_, err = logic.NewEmailLogic(s.svcCtx).RecoverEmailOffline(ctx, 2, "OPS-2026-001")
	require.NoError(t, err)
	require.NoError(t, db.Model(&model.EmailRecovery{}).Where("user_id=2").UpdateColumn("expires_at", time.Now().Unix()-1).Error)
	resetEmailRate(t, s.svcCtx.DB)
	denyJoint(t, s, ctx, "bob", "expired@example.test")
}

// TestPasswordEmailRequired_DirectHTTP 验证 Auth 直连 HTTP 与 RPC 共用最终因素校验。
func TestPasswordEmailRequired_DirectHTTP(t *testing.T) {
	s, ctx, sink := jointFixture(t)
	for _, withProof := range []bool{false, true} {
		payload := map[string]string{"account": "alice", "password": "safe-password"}
		if withProof {
			out := beginJoint(t, s, ctx, "login", "alice", "", "")
			payload["transaction"] = out.Transaction
			payload["email_code"] = sink.code
		}
		raw, err := json.Marshal(payload)
		require.NoError(t, err)
		r := httptest.NewRequest("POST", "/blade-auth/oauth/token", strings.NewReader(string(raw))).WithContext(ctx)
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		handler.TokenHandler(s.svcCtx)(w, r)
		var response struct {
			Success bool `json:"success"`
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &response))
		require.Equal(t, withProof, response.Success, w.Body.String())
	}
}

// TestPasswordEmailRequired_AmbiguousIdentityAndAliasRate 验证身份冲突拒绝与邮箱别名共享频控。
func TestPasswordEmailRequired_AmbiguousIdentityAndAliasRate(t *testing.T) {
	for _, account := range []string{"alice", "login@example.test"} {
		t.Run(account, func(t *testing.T) {
			s, ctx, sink := jointFixture(t)
			require.NoError(t, s.svcCtx.DB.WithContext(ctx).Create(&model.User{ID: 2, TenantID: "100001", Account: account, Status: 1}).Error)
			captcha, err := pkgredis.GenerateCaptcha(ctx, time.Minute)
			require.NoError(t, err)
			out, err := s.SendEmailCode(ctx, &authv1.SendEmailCodeRequest{Purpose: "login", Account: account, Password: "safe-password", CaptchaKey: captcha.Key, CaptchaCode: captcha.Code, ClientIp: "192.0.2.1"})
			require.Error(t, err)
			require.Nil(t, out)
			require.Empty(t, sink.code, "重复账号或账号/邮箱冲突不能任取一名用户发送")
			_, err = s.Login(ctx, &authv1.LoginRequest{Account: account, Password: "safe-password", EmailCode: "123456"})
			require.Error(t, err)
		})
	}
	s, ctx, _ := jointFixture(t)
	beginJoint(t, s, ctx, "login", "alice", "", "")
	captcha, err := pkgredis.GenerateCaptcha(ctx, time.Minute)
	require.NoError(t, err)
	_, err = s.SendEmailCode(ctx, &authv1.SendEmailCodeRequest{Purpose: "login", Account: "login@example.test", Password: "safe-password", CaptchaKey: captcha.Key, CaptchaCode: captcha.Code, ClientIp: "192.0.2.1"})
	require.Error(t, err, "切换账号和邮箱不能重复向同一邮箱发送")
}

// TestTwoStageBinding_TargetRecipientRate 验证改绑第二阶段也遵守实际目标邮箱的共享发送窗口。
func TestTwoStageBinding_TargetRecipientRate(t *testing.T) {
	s, ctx, sink := jointFixture(t)
	password, err := model.HashPassword("safe-password")
	require.NoError(t, err)
	db := s.svcCtx.DB.WithContext(ctx)
	require.NoError(t, db.Create(&model.User{ID: 2, TenantID: "100001", Account: "bob", Password: password, Status: 1}).Error)
	require.NoError(t, db.Create(&model.EmailBinding{ID: 12, TenantID: "100001", UserID: 2, Email: "target@example.test"}).Error)
	beginJoint(t, s, ctx, "login", "bob", "", "")
	actor := jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 1})
	out := beginJoint(t, s, actor, "bind", "", "target@example.test", "")
	_, err = s.VerifyEmailCode(actor, &authv1.VerifyEmailCodeRequest{Purpose: "bind", Password: "safe-password", Transaction: out.Transaction, Code: sink.code})
	require.Error(t, err, "不能以改绑第二阶段绕过目标邮箱限频")
	var pending int64
	require.NoError(t, db.Model(&model.EmailFlow{}).Where("user_id=1 AND purpose=?", "bind_target").Count(&pending).Error)
	require.Zero(t, pending)
}
