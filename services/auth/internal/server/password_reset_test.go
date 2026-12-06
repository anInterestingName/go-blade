// Package server 验证密码重置 RPC 的公开行为与事务副作用。
package server

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	pkgcaptcha "github.com/go-blade/pkg/captcha"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/auth/internal/mail"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

const resetEmail = "reset-admin1@example.test"

type resetInbox chan string

// Send 记录隔离测试邮件中的验证码。
func (i resetInbox) Send(_ context.Context, _, code string) error {
	i <- code
	return nil
}

type resetFailFirst struct {
	resetInbox
	firstStarted chan struct{}
	release      <-chan struct{}
	calls        atomic.Int32
}

// Send 暂停首批邮件并模拟迟到的 SMTP 失败。
func (i *resetFailFirst) Send(ctx context.Context, to, code string) error {
	if i.calls.Add(1) != 1 {
		return i.resetInbox.Send(ctx, to, code)
	}
	close(i.firstStarted)
	select {
	case <-i.release:
		return errors.New("isolated SMTP failure")
	case <-ctx.Done():
		return ctx.Err()
	}
}

// TestPasswordResetLateMailFailurePreservesResend 验证迟到的邮件失败回调不能误删重发事务。
func TestPasswordResetLateMailFailurePreservesResend(t *testing.T) {
	s, db, ctx, inbox := resetFixture(t)
	require.NoError(t, s.svcCtx.MailQueue.Close(ctx))
	release := make(chan struct{}, 1)
	sender := &resetFailFirst{resetInbox: inbox, firstStarted: make(chan struct{}), release: release}
	useResetInbox(t, s, sender)
	t.Cleanup(func() { close(release) })
	first, err := s.SendPasswordResetCode(ctx, resetCaptcha(t, ctx, resetEmail))
	require.NoError(t, err)
	select {
	case <-sender.firstStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("首批邮件尚未开始投递")
	}
	require.NoError(t, db.WithContext(ctx).Model(&model.EmailRate{}).Where("count = ?", 1).
		UpdateColumn("expires_at", time.Now().Unix()).Error)
	next := startReset(t, s, ctx, resetEmail, inbox)
	require.NotEqual(t, first.Transaction, next.Transaction)
	// 放行首批失败并等待失败回调执行完毕。
	release <- struct{}{}
	require.NoError(t, s.svcCtx.MailQueue.Close(ctx))
	out, err := s.ConfirmPasswordReset(ctx, next)
	require.NoError(t, err)
	require.True(t, out.GetReset_())
}

func (i resetInbox) receive(t *testing.T) string {
	t.Helper()
	select {
	case code := <-i:
		return code
	case <-time.After(3 * time.Second):
		t.Fatal("未收到重置验证码")
		return ""
	}
}

func useResetInbox(t *testing.T, s *AuthServer, sender mail.Sender) {
	t.Helper()
	s.svcCtx.MailSender = sender
	s.svcCtx.MailQueue = mail.NewDispatcher(sender)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		require.NoError(t, s.svcCtx.MailQueue.Close(ctx))
	})
}

func resetFixture(t *testing.T) (*AuthServer, *gorm.DB, context.Context, resetInbox) {
	t.Helper()
	s, db, _, _, _, _ := authFixture(t)
	ctx := tenant.WithTenant(t.Context(), "100001")
	require.NoError(t, db.AutoMigrate(&model.Tenant{}, &model.EmailFlow{}, &model.BrowserSession{}, &model.ConsumedSessionCredential{}))
	require.NoError(t, db.Create(&model.Tenant{ID: 1, TenantID: "100001", Status: 1}).Error)
	require.NoError(t, db.WithContext(ctx).Model(&model.User{}).Where("id = ?", 1).
		Updates(map[string]any{"account": resetEmail, "email": resetEmail, "update_user": 99, "update_time": time.Unix(1, 0)}).Error)
	s.svcCtx.Config.Auth.BrowserSessionEnabled = true
	inbox := make(resetInbox, 10)
	useResetInbox(t, s, inbox)
	return s, db, ctx, inbox
}

func resetCaptcha(t *testing.T, ctx context.Context, email string) *authv1.SendPasswordResetCodeRequest {
	t.Helper()
	captcha, err := pkgcaptcha.GenerateCaptcha(ctx, time.Minute)
	require.NoError(t, err)
	return &authv1.SendPasswordResetCodeRequest{Email: email, CaptchaKey: captcha.Key, CaptchaCode: captcha.Code, ClientIp: "192.0.2.48"}
}

func startReset(t *testing.T, s *AuthServer, ctx context.Context, email string, inbox resetInbox) *authv1.ConfirmPasswordResetRequest {
	t.Helper()
	out, err := s.SendPasswordResetCode(ctx, resetCaptcha(t, ctx, email))
	require.NoError(t, err)
	require.True(t, out.Accepted)
	require.Len(t, out.Transaction, 64)
	require.EqualValues(t, 60, out.RetryAfterSeconds)
	require.Nil(t, out.TokenResult)
	return &authv1.ConfirmPasswordResetRequest{Email: email, Transaction: out.Transaction, EmailCode: inbox.receive(t), NewPassword: " New-Password-2 ", ConfirmPassword: " New-Password-2 "}
}

func browserLoginWithPassword(t *testing.T, s *AuthServer, ctx context.Context, email, password string, remember bool) (*authv1.BrowserSessionResponse, error) {
	t.Helper()
	proof := resetCaptcha(t, ctx, email)
	return s.LoginBrowserSession(ctx, &authv1.BrowserSessionLoginRequest{RememberLogin: remember, Login: &authv1.LoginRequest{
		Account: email, Password: password, CaptchaKey: proof.CaptchaKey, CaptchaCode: proof.CaptchaCode,
	}})
}

// TestPasswordResetRevokesSessionsAndUnlocks 验证正常管理员可重置密码并撤销普通与记住登录会话。
func TestPasswordResetRevokesSessionsAndUnlocks(t *testing.T) {
	s, db, ctx, inbox := resetFixture(t)
	require.NoError(t, db.WithContext(ctx).Create(&model.Role{ID: 2, TenantID: "100001", RoleAlias: "administrator", RoleName: "管理员", IsDeleted: 0}).Error)
	require.NoError(t, db.WithContext(ctx).Model(&model.User{}).Where("id = ?", 1).UpdateColumn("role_id", "2").Error)
	require.NoError(t, db.Use(database.NewAuditPlugin()))
	ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 99})
	checkResetLifecycle(t, s, db, ctx, inbox)
}

func checkResetLifecycle(t *testing.T, s *AuthServer, db *gorm.DB, ctx context.Context, inbox resetInbox) {
	t.Helper()
	ordinary, err := browserLoginWithPassword(t, s, ctx, resetEmail, "safe-password", false)
	require.NoError(t, err)
	remembered, err := browserLoginWithPassword(t, s, ctx, resetEmail, "safe-password", true)
	require.NoError(t, err)
	for range 5 {
		_, err := browserLoginWithPassword(t, s, ctx, resetEmail, "incorrect-password", false)
		require.Error(t, err)
	}
	_, err = browserLoginWithPassword(t, s, ctx, resetEmail, "safe-password", false)
	require.Error(t, err, "正确密码也受临时锁定限制")
	proof := startReset(t, s, ctx, " RESET-ADMIN1@example.test ", inbox)
	proof.Email = resetEmail
	_, err = s.ConfirmPasswordReset(tenant.WithTenant(ctx, "100002"), proof)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = s.VerifyEmailCode(ctx, &authv1.VerifyEmailCodeRequest{Purpose: "enroll", Transaction: proof.Transaction, Code: proof.EmailCode})
	require.Error(t, err, "重置事务不能用于邮箱绑定")
	result := make(chan error, 2)
	start := make(chan struct{})
	for range 2 {
		go func() {
			<-start
			out, err := s.ConfirmPasswordReset(ctx, proof)
			if err == nil && !out.GetReset_() {
				err = status.Error(codes.Internal, "missing reset result")
			}
			result <- err
		}()
	}
	close(start)
	first, second := <-result, <-result
	if first != nil {
		first, second = second, first
	}
	require.NoError(t, first)
	require.Equal(t, codes.InvalidArgument, status.Code(second))
	for _, old := range []*authv1.BrowserSessionResponse{ordinary, remembered} {
		_, err := s.RefreshBrowserSession(ctx, &authv1.BrowserSessionCredentialRequest{Credential: old.Credential})
		require.Error(t, err)
	}
	var user model.User
	require.NoError(t, db.WithContext(ctx).First(&user, 1).Error)
	require.EqualValues(t, 1, user.SecurityRevision)
	require.Zero(t, user.UpdateUser)
	require.True(t, user.UpdateTime.After(time.Unix(1, 0)))
	var revoked int64
	require.NoError(t, db.WithContext(ctx).Model(&model.BrowserSession{}).
		Where("owner_tenant = ? AND user_id = 1 AND revoked_at > 0", tenant.FromTenant(ctx)).Count(&revoked).Error)
	require.EqualValues(t, 2, revoked)
	_, err = browserLoginWithPassword(t, s, ctx, resetEmail, "safe-password", false)
	require.Error(t, err)
	_, err = browserLoginWithPassword(t, s, ctx, resetEmail, proof.NewPassword, false)
	require.NoError(t, err)
}

// TestPasswordResetUniformAcceptance 验证无资格邮箱统一受理并占用同样的收件人限额。
func TestPasswordResetUniformAcceptance(t *testing.T) {
	for _, scenario := range []string{"missing", "frozen", "deleted", "foreign", "unbound"} {
		t.Run(scenario, func(t *testing.T) {
			s, db, ctx, inbox := resetFixture(t)
			email := resetEmail
			switch scenario {
			case "missing":
				email = "missing@example.test"
			case "frozen":
				require.NoError(t, db.WithContext(ctx).Model(&model.User{}).Where("id = 1").UpdateColumn("status", 2).Error)
			case "deleted":
				require.NoError(t, db.WithContext(ctx).Model(&model.User{}).Where("id = 1").UpdateColumn("is_deleted", 1).Error)
			case "foreign":
				require.NoError(t, db.Create(&model.Tenant{ID: 2, TenantID: "100002", Status: 1}).Error)
				ctx = tenant.WithTenant(ctx, "100002")
			case "unbound":
				s.svcCtx.Config.Auth.PasswordEmailRequired = true
			}
			req := resetCaptcha(t, ctx, email)
			out, err := s.SendPasswordResetCode(ctx, req)
			require.NoError(t, err)
			require.True(t, out.Accepted)
			require.Len(t, out.Transaction, 64)
			require.EqualValues(t, 60, out.RetryAfterSeconds)
			require.Nil(t, out.TokenResult)
			_, err = s.SendPasswordResetCode(ctx, req)
			require.Equal(t, codes.InvalidArgument, status.Code(err), "图形验证码已消费")
			_, err = s.SendPasswordResetCode(ctx, resetCaptcha(t, ctx, email))
			require.ErrorContains(t, err, "验证码发送过于频繁")
			var count int64
			require.NoError(t, db.WithContext(ctx).Model(&model.EmailFlow{}).Count(&count).Error)
			require.Zero(t, count)
			require.NoError(t, s.svcCtx.MailQueue.Close(ctx))
			require.Empty(t, inbox)
			_, err = s.ConfirmPasswordReset(ctx, &authv1.ConfirmPasswordResetRequest{
				Email: email, Transaction: out.Transaction, EmailCode: "123456", NewPassword: "Password-123", ConfirmPassword: "Password-123",
			})
			require.Equal(t, codes.InvalidArgument, status.Code(err))
			require.ErrorContains(t, err, "邮箱验证码错误或已失效")
		})
	}
}

// TestPasswordResetAttemptQuotas 验证无效图形码请求也消耗 IP 和租户尝试额度。
func TestPasswordResetAttemptQuotas(t *testing.T) {
	for _, scenario := range []struct {
		name  string
		limit int
		ips   int
	}{
		{name: "ip", limit: 20, ips: 1},
		{name: "tenant", limit: 500, ips: 26},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			s, _, ctx, _ := resetFixture(t)
			for index := range scenario.limit {
				_, err := s.SendPasswordResetCode(ctx, &authv1.SendPasswordResetCodeRequest{
					Email: resetEmail, CaptchaKey: "unissued", CaptchaCode: "1234",
					ClientIp: fmt.Sprintf("192.0.2.%d", 1+index%scenario.ips),
				})
				require.ErrorContains(t, err, "图形验证码错误或已失效")
			}
			_, err := s.SendPasswordResetCode(ctx, &authv1.SendPasswordResetCodeRequest{
				Email: resetEmail, CaptchaKey: "unissued", CaptchaCode: "1234",
				ClientIp: fmt.Sprintf("192.0.2.%d", scenario.ips),
			})
			require.ErrorContains(t, err, "验证码发送过于频繁")
		})
	}
}

// TestPasswordResetCredentialLifetime 验证错码持久累计、过期、重发、身份变更与严格模式绑定。
func TestPasswordResetCredentialLifetime(t *testing.T) {
	for _, scenario := range []string{"attempts", "expired", "resent", "password", "email", "strict"} {
		t.Run(scenario, func(t *testing.T) {
			s, db, ctx, inbox := resetFixture(t)
			db = db.WithContext(ctx)
			if scenario == "strict" {
				s.svcCtx.Config.Auth.PasswordEmailRequired = true
				require.NoError(t, db.Create(&model.EmailBinding{ID: 10, TenantID: "100001", UserID: 1, Email: resetEmail}).Error)
			}
			proof := startReset(t, s, ctx, resetEmail, inbox)
			var next *authv1.ConfirmPasswordResetRequest
			switch scenario {
			case "attempts":
				wrong := "000000"
				if proof.EmailCode == wrong {
					wrong = "000001"
				}
				for attempts := 1; attempts <= 5; attempts++ {
					_, err := s.ConfirmPasswordReset(ctx, &authv1.ConfirmPasswordResetRequest{
						Email: proof.Email, Transaction: proof.Transaction, EmailCode: wrong,
						NewPassword: proof.NewPassword, ConfirmPassword: proof.ConfirmPassword,
					})
					require.Equal(t, codes.InvalidArgument, status.Code(err))
					var flow model.EmailFlow
					require.NoError(t, db.First(&flow).Error)
					require.Equal(t, attempts, flow.Attempts)
				}
			case "expired":
				require.NoError(t, db.Model(&model.EmailFlow{}).Where("purpose = ?", "reset_password").UpdateColumn("expires_at", time.Now().Unix()).Error)
			case "resent":
				require.NoError(t, db.Model(&model.EmailRate{}).Where("count = ?", 1).UpdateColumn("expires_at", time.Now().Unix()).Error)
				next = startReset(t, s, ctx, resetEmail, inbox)
				require.NotEqual(t, proof.Transaction, next.Transaction)
			case "password":
				require.NoError(t, db.Model(&model.User{}).Where("id = 1").UpdateColumn("password", "changed-hash").Error)
			case "email":
				require.NoError(t, db.Model(&model.User{}).Where("id = 1").UpdateColumn("email_revision", 1).Error)
			case "strict":
				next = proof
				proof = &authv1.ConfirmPasswordResetRequest{Email: "other@example.test", Transaction: next.Transaction, EmailCode: next.EmailCode, NewPassword: next.NewPassword, ConfirmPassword: next.ConfirmPassword}
			}
			_, err := s.ConfirmPasswordReset(ctx, proof)
			require.Equal(t, codes.InvalidArgument, status.Code(err))
			if next != nil {
				out, err := s.ConfirmPasswordReset(ctx, next)
				require.NoError(t, err)
				require.True(t, out.GetReset_())
			}
		})
	}
}

// TestPasswordResetRequiresReadyMailAndValidPassword 验证关闭时拒绝发码和确认，且密码校验不会消费验证码。
func TestPasswordResetRequiresReadyMailAndValidPassword(t *testing.T) {
	s, _, ctx, inbox := resetFixture(t)
	s.svcCtx.Config.Email.Enabled = false
	cfg, err := s.GetEmailLoginConfig(ctx, nil)
	require.NoError(t, err)
	require.False(t, cfg.Enabled)
	_, err = s.SendPasswordResetCode(ctx, nil)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	_, err = s.ConfirmPasswordReset(ctx, nil)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	s.svcCtx.Config.Email.Enabled = true
	proof := startReset(t, s, ctx, resetEmail, inbox)
	for _, password := range []string{"pass1", strings.Repeat("密", 21) + "a1", "abcdefgh", "12345678", "RESET-ADMIN1@example.test"} {
		_, err := s.ConfirmPasswordReset(ctx, &authv1.ConfirmPasswordResetRequest{
			Email: proof.Email, Transaction: proof.Transaction, EmailCode: proof.EmailCode, NewPassword: password, ConfirmPassword: password,
		})
		require.Equal(t, codes.InvalidArgument, status.Code(err))
	}
	_, err = s.ConfirmPasswordReset(ctx, &authv1.ConfirmPasswordResetRequest{
		Email: proof.Email, Transaction: proof.Transaction, EmailCode: proof.EmailCode,
		NewPassword: proof.NewPassword, ConfirmPassword: strings.TrimSpace(proof.NewPassword),
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	out, err := s.ConfirmPasswordReset(ctx, proof)
	require.NoError(t, err)
	require.True(t, out.GetReset_())
}
