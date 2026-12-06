// Package server 验证联合登录纠错不会占用邮件冷却或进入虚假的邮箱验证阶段。
package server

import (
	"context"
	"testing"
	"time"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	pkgcaptcha "github.com/go-blade/pkg/captcha"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/stretchr/testify/require"
)

// TestEmailLoginWrongCodeRetry 验证邮箱码首次输错后，原事务仍允许正确码完成登录。
func TestEmailLoginWrongCodeRetry(t *testing.T) {
	for _, entrypoint := range []string{"token", "email", "oidc"} {
		t.Run(entrypoint, func(t *testing.T) {
			s, ctx, sink := jointFixture(t)
			challenge := ""
			if entrypoint == "oidc" {
				s.svcCtx.HydraClient = &jointHydra{}
				challenge = "retry-challenge"
			}
			start := beginJoint(t, s, ctx, "login", "alice", "", challenge)
			correctCode := sink.code
			wrongCode := "000000"
			if wrongCode == correctCode {
				wrongCode = "000001"
			}
			login := func(ctx context.Context, code string) error {
				switch entrypoint {
				case "email":
					out, err := s.VerifyEmailCode(ctx, &authv1.VerifyEmailCodeRequest{
						Purpose: "login", Account: "alice", Password: "safe-password", Transaction: start.Transaction, Code: code,
					})
					if err == nil {
						require.NotEmpty(t, out.TokenResult.AccessToken)
					}
					return err
				case "oidc":
					out, err := s.AcceptLoginChallenge(ctx, &authv1.AcceptLoginChallengeRequest{
						LoginChallenge: challenge, Account: "alice", Password: "safe-password", Transaction: start.Transaction, EmailCode: code,
					})
					if err == nil {
						require.NotEmpty(t, out.RedirectTo)
					}
					return err
				default:
					out, err := s.Login(ctx, &authv1.LoginRequest{
						Account: "alice", Password: "safe-password", Transaction: start.Transaction, EmailCode: code,
					})
					if err == nil {
						require.NotEmpty(t, out.TokenResult.AccessToken)
					}
					return err
				}
			}
			require.Error(t, login(ctx, wrongCode))
			var pending model.EmailFlow
			require.NoError(t, s.svcCtx.DB.WithContext(ctx).First(&pending).Error)
			require.Equal(t, 1, pending.Attempts)
			require.NoError(t, login(ctx, correctCode), "首次输错后原邮件验证码应仍可登录")
			require.Error(t, login(ctx, correctCode), "登录成功后验证码应只能消费一次")
		})
	}
}

// TestEmailLoginWrongPasswordRetry 验证密码错误返回统一失败，并允许立即改正后发送。
func TestEmailLoginWrongPasswordRetry(t *testing.T) {
	s, ctx, sink := jointFixture(t)
	request := func(password string) (*authv1.EmailCodeResponse, error) {
		captcha, err := pkgcaptcha.GenerateCaptcha(ctx, time.Minute)
		require.NoError(t, err)
		return s.SendEmailCode(ctx, &authv1.SendEmailCodeRequest{
			Purpose: "login", Account: "alice", Password: password,
			CaptchaKey: captcha.Key, CaptchaCode: captcha.Code, ClientIp: "192.0.2.1",
		})
	}
	failed, err := request("incorrect-fixture")
	require.Error(t, err, "错误密码不得产生邮箱验证响应")
	require.Nil(t, failed)
	require.Empty(t, sink.code)
	var flows int64
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).Model(&model.EmailFlow{}).Count(&flows).Error)
	require.Zero(t, flows)
	out, err := request("safe-password")
	require.NoError(t, err, "改正密码后不应被上次错误尝试的一分钟窗口阻塞")
	require.True(t, out.Accepted)
	require.Len(t, out.Transaction, 64)
	require.Len(t, sink.code, 6)
}

// TestEmailLoginResumeDuringCooldown 验证原事务可在发送冷却内继续，且密码错误仍被拒绝。
func TestEmailLoginResumeDuringCooldown(t *testing.T) {
	s, ctx, sink := jointFixture(t)
	start := beginJoint(t, s, ctx, "login", "alice", "", "")
	originalCode := sink.code
	sink.code = ""
	var original model.EmailFlow
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).First(&original).Error)
	resume := func(password string) (*authv1.EmailCodeResponse, error) {
		captcha, err := pkgcaptcha.GenerateCaptcha(ctx, time.Minute)
		require.NoError(t, err)
		return s.SendEmailCode(ctx, &authv1.SendEmailCodeRequest{
			Purpose: "login", Account: "alice", Password: password,
			CaptchaKey: captcha.Key, CaptchaCode: captcha.Code, ClientIp: "192.0.2.1", Transaction: start.Transaction,
		})
	}
	failed, err := resume("incorrect-fixture")
	require.Error(t, err)
	require.Nil(t, failed)
	out, err := resume("safe-password")
	require.NoError(t, err)
	require.True(t, out.Reused)
	require.Equal(t, start.Transaction, out.Transaction)
	require.True(t, out.RetryAfterSeconds > 0 && out.RetryAfterSeconds <= 60)
	require.Empty(t, sink.code, "继续原事务不得再次调用邮件发送器")
	var pending model.EmailFlow
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).First(&pending).Error)
	require.Equal(t, original.ExpiresAt, pending.ExpiresAt)
	require.Equal(t, original.Attempts, pending.Attempts)
	_, err = s.Login(ctx, &authv1.LoginRequest{Account: "alice", Password: "safe-password", Transaction: out.Transaction, EmailCode: originalCode})
	require.NoError(t, err, "继续使用原邮件验证码可以完成登录")
}

// TestEmailLoginResumeRejectsInvalidProof 验证失效事务不能被继续操作恢复或换绑。
func TestEmailLoginResumeRejectsInvalidProof(t *testing.T) {
	for _, scenario := range []string{"expired", "attempts", "password", "user", "purpose", "challenge", "tenant"} {
		t.Run(scenario, func(t *testing.T) {
			s, ctx, sink := jointFixture(t)
			s.svcCtx.HydraClient = &jointHydra{}
			start := beginJoint(t, s, ctx, "login", "alice", "", "original")
			sink.code = ""
			password := "safe-password"
			db := s.svcCtx.DB.WithContext(ctx)
			captcha, err := pkgcaptcha.GenerateCaptcha(ctx, time.Minute)
			require.NoError(t, err)
			req := &authv1.SendEmailCodeRequest{Purpose: "login", Account: "alice", Password: password, Transaction: start.Transaction, LoginChallenge: "original", CaptchaKey: captcha.Key, CaptchaCode: captcha.Code, ClientIp: "192.0.2.1"}
			switch scenario {
			case "expired":
				require.NoError(t, db.Model(&model.EmailFlow{}).Where("1=1").UpdateColumn("expires_at", time.Now().Add(-time.Second).Unix()).Error)
			case "attempts":
				require.NoError(t, db.Model(&model.EmailFlow{}).Where("1=1").UpdateColumn("attempts", 5).Error)
			case "password":
				hash, err := model.HashPassword("updated-fixture")
				require.NoError(t, err)
				require.NoError(t, db.Model(&model.User{}).Where("id=1").UpdateColumn("password", hash).Error)
				req.Password = "updated-fixture"
			case "user":
				hash, err := model.HashPassword(password)
				require.NoError(t, err)
				require.NoError(t, db.Create(&model.User{ID: 2, TenantID: "100001", Account: "bob", Password: hash, Status: 1}).Error)
				require.NoError(t, db.Create(&model.EmailBinding{ID: 20, TenantID: "100001", UserID: 2, Email: "bob@example.test"}).Error)
				req.Account = "bob"
			case "purpose":
				req.Purpose, req.Email = "enroll", "target@example.test"
			case "challenge":
				req.LoginChallenge = "another"
			case "tenant":
				ctx = tenant.WithTenant(ctx, "200002")
				hash, err := model.HashPassword(password)
				require.NoError(t, err)
				otherDB := s.svcCtx.DB.WithContext(ctx)
				require.NoError(t, otherDB.Create(&model.User{ID: 2, TenantID: "200002", Account: "alice", Password: hash, Status: 1}).Error)
				require.NoError(t, otherDB.Create(&model.EmailBinding{ID: 20, TenantID: "200002", UserID: 2, Email: "other@example.test"}).Error)
			}
			out, err := s.SendEmailCode(ctx, req)
			require.Error(t, err)
			require.Nil(t, out)
			require.Empty(t, sink.code)
		})
	}
}
