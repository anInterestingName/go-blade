// Package logic 实现租户内匿名邮箱验证码重置密码。
package logic

import (
	"context"
	"crypto/hmac"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	pkgcaptcha "github.com/go-blade/pkg/captcha"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/auth/internal/mail"
	"github.com/go-blade/services/auth/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const passwordResetPurpose = "reset_password"

func invalidPasswordReset(ctx context.Context) error {
	return status.Error(codes.InvalidArgument, i18n.Text(ctx, "邮箱验证码错误或已失效，请重新获取验证码", "The email verification code is invalid or has expired. Request a new code."))
}

func passwordResetUnavailable(ctx context.Context) error {
	return xerr.ToGrpcError(xerr.NewLocalizedCodeError(ctx, xerr.ServiceUnavailable, "密码重置暂不可用，请稍后重试", "Password reset is temporarily unavailable. Please try again later."))
}

func (s *EmailLogic) passwordResetReady(ctx context.Context, requestedTenant string) error {
	if requestedTenant != "" && requestedTenant != tenant.FromTenant(ctx) {
		return status.Error(codes.PermissionDenied, i18n.Text(ctx, "租户信息不匹配", "The tenant does not match the request"))
	}
	enabled, err := readRuntimeAuthSwitch(ctx, s.svcCtx, tenant.FromTenant(ctx), authv1.PasswordResetEnabled, settings.ReadAuthoritative)
	if err != nil {
		return passwordResetUnavailable(ctx)
	}
	if !enabled {
		return xerr.ToGrpcError(xerr.NewLocalizedCodeError(ctx, xerr.AuthPasswordResetDisabled, "当前租户未开放自助找回密码", "Self-service password reset is currently disabled for this tenant"))
	}
	if err := s.emailReady(ctx); err != nil {
		return err
	}
	if s.svcCtx.MailQueue == nil {
		return passwordResetUnavailable(ctx)
	}
	return nil
}

func digits(value string, length int) bool {
	return len(value) == length && strings.Trim(value, "0123456789") == ""
}

// SendPasswordResetCode 校验人机凭证并以统一响应受理匿名重置发码。
func (s *EmailLogic) SendPasswordResetCode(ctx context.Context, req *authv1.SendPasswordResetCodeRequest) (*authv1.EmailCodeResponse, error) {
	ctx = database.WithSensitiveSQL(ctx)
	if err := s.passwordResetReady(ctx, req.GetTenantId()); err != nil {
		return nil, err
	}
	email, err := normalizeEmail(req.GetEmail())
	if err != nil {
		return nil, err
	}
	if err := s.emailAttemptRate(ctx, req.GetClientIp()); err != nil {
		return nil, err
	}
	if !digits(req.GetCaptchaCode(), pkgcaptcha.DefaultCaptchaLength) {
		return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "图形验证码错误或已失效", "The CAPTCHA code is invalid or has expired"))
	}
	ok, err := pkgcaptcha.VerifyCaptcha(ctx, req.GetCaptchaKey(), req.GetCaptchaCode(), true)
	if err != nil {
		return nil, passwordResetUnavailable(ctx)
	}
	if !ok {
		return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "图形验证码错误或已失效", "The CAPTCHA code is invalid or has expired"))
	}
	if err := s.emailRecipientRate(ctx, email, time.Now().Unix()); err != nil {
		return nil, err
	}

	tenantID := tenant.FromTenant(ctx)
	var row *model.EmailFlow
	var token, code string
	err = s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var owner model.Tenant
		err := tx.Clauses(clause.Locking{Strength: "SHARE"}).
			Where("tenant_id = ? AND status = 1 AND is_deleted = 0", tenantID).First(&owner).Error
		if err != nil {
			return err
		}
		user, err := s.findPasswordResetUser(ctx, tx, email)
		if err != nil {
			return err
		}
		row, token, code, err = s.newFlow(ctx, user, passwordResetPurpose, email, "", time.Now().Unix())
		if err != nil {
			return err
		}
		return s.storeFlow(ctx, tx, row)
	})
	if errors.Is(err, gorm.ErrRecordNotFound) {
		token, err = randomFlowToken()
		row = nil
	}
	if err != nil {
		return nil, passwordResetUnavailable(ctx)
	}
	if row != nil {
		s.queuePasswordReset(ctx, row, code)
	}
	return &authv1.EmailCodeResponse{Accepted: true, Transaction: token, RetryAfterSeconds: emailRecipientWindowSeconds}, nil
}

func (s *EmailLogic) findPasswordResetUser(ctx context.Context, tx *gorm.DB, email string) (*model.User, error) {
	tenantID := tenant.FromTenant(ctx)
	query := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("tenant_id = ? AND is_deleted = 0 AND status = 1", tenantID)
	emailAccount := s.svcCtx.Config.Auth.UsesEmailAccount()
	switch {
	case emailAccount:
		query = query.Where("account = ? AND email = ?", email, email)
	case s.svcCtx.Config.Auth.PasswordEmailRequired:
		var binding model.EmailBinding
		if err := tx.Where("tenant_id = ? AND email = ?", tenantID, email).First(&binding).Error; err != nil {
			return nil, err
		}
		if binding.Email != email {
			return nil, gorm.ErrRecordNotFound
		}
		query = query.Where("id = ? AND email_revision = ?", binding.UserID, binding.ProfileRevision)
	default:
		return nil, gorm.ErrRecordNotFound
	}
	var user model.User
	if err := query.First(&user).Error; err != nil {
		return nil, err
	}
	// 数据库排序规则可能把不同字符视为相等，发信前按账号规范再次确认地址。
	if emailAccount && (user.Account != email || user.Email != email) {
		return nil, gorm.ErrRecordNotFound
	}
	return &user, nil
}

func (s *EmailLogic) queuePasswordReset(ctx context.Context, row *model.EmailFlow, code string) {
	failed := func(cleanup context.Context) {
		cleanup = database.WithSensitiveSQL(tenant.WithTenant(cleanup, row.TenantID))
		_ = s.svcCtx.DB.WithContext(cleanup).
			Where(emailKey(row.Key)).Where("tenant_id = ? AND purpose = ? AND digest = ?", row.TenantID, passwordResetPurpose, row.Digest).
			Delete(&model.EmailFlow{}).Error
		logger.Component("auth.password_reset").Error(cleanup, "password reset mail delivery failed",
			logger.Event("auth.password_reset.delivery.failed"),
		)
	}
	if err := s.svcCtx.MailQueue.Submit(tenant.WithTenant(ctx, row.TenantID), mail.Delivery{To: row.Email, Code: code, Purpose: mail.PurposePasswordReset, Failed: failed}); err != nil {
		// 维持受理响应一致，独立清理未能投递的批次。
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		failed(cleanup)
	}
}

// ConfirmPasswordReset 单次消费邮箱验证码并原子更新密码与浏览器会话。
func (s *EmailLogic) ConfirmPasswordReset(ctx context.Context, req *authv1.ConfirmPasswordResetRequest) (*authv1.ConfirmPasswordResetResponse, error) {
	// 邮箱凭证授权的是匿名重置，审计主体固定为系统。
	ctx = jwt.WithClaims(database.WithSensitiveSQL(ctx), nil)
	if err := s.passwordResetReady(ctx, req.GetTenantId()); err != nil {
		return nil, err
	}
	email, err := normalizeEmail(req.GetEmail())
	if err != nil || len(req.GetTransaction()) != 64 || !digits(req.GetEmailCode(), 6) {
		return nil, invalidPasswordReset(ctx)
	}
	policy, err := readRuntimeAuthSecurityPolicyStrict(ctx, s.svcCtx, tenant.FromTenant(ctx), settings.ReadAuthoritative)
	if err != nil {
		return nil, passwordResetUnavailable(ctx)
	}
	minPwdLen := policy.PasswordMinLength
	password := req.GetNewPassword()
	if password != req.GetConfirmPassword() || !utf8.ValidString(password) ||
		!isValidRegisterPassword(password, email, minPwdLen, DefaultRegisterPasswordMaxLen) {
		return nil, status.Error(
			codes.InvalidArgument,
			fmt.Sprintf(
				i18n.Text(ctx, "新密码与确认密码必须一致，且为 %d–%d 字节、包含英文字母和数字，并且与邮箱不同", "The passwords must match. Use %d–%d bytes with letters and digits, and choose a password different from your email address."),
				minPwdLen,
				DefaultRegisterPasswordMaxLen,
			),
		)
	}

	tenantID := tenant.FromTenant(ctx)
	key := s.emailHash("flow", req.GetTransaction())
	db := s.svcCtx.DB.WithContext(ctx)
	var pending model.EmailFlow
	err = db.Where(emailKey(key)).Where("tenant_id = ? AND purpose = ? AND attempts < 5 AND expires_at > ?", tenantID, passwordResetPurpose, time.Now().Unix()).First(&pending).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, invalidPasswordReset(ctx)
	}
	if err != nil {
		return nil, passwordResetUnavailable(ctx)
	}
	if pending.Email != email {
		return nil, invalidPasswordReset(ctx)
	}
	if !hmac.Equal([]byte(pending.Digest), []byte(s.emailHash(key, req.GetEmailCode()))) {
		err = db.Transaction(func(tx *gorm.DB) error {
			user, owner, err := lockSessionOwner(ctx, tx, tenantID, pending.UserID.Int64())
			if err != nil {
				return err
			}
			if owner.Status != 1 || owner.IsDeleted != 0 || user.Status != 1 || user.IsDeleted != 0 {
				return gorm.ErrRecordNotFound
			}
			var flow model.EmailFlow
			if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
				Where(emailKey(key)).Where("tenant_id = ? AND user_id = ? AND purpose = ?", tenantID, user.ID, passwordResetPurpose).
				First(&flow).Error; err != nil {
				return err
			}
			if flow.Email != email || flow.Revision != user.EmailRevision || flow.ExpiresAt <= time.Now().Unix() ||
				flow.Attempts >= 5 || !hmac.Equal([]byte(flow.PasswordDigest), []byte(s.emailHash("password", user.Password))) {
				return gorm.ErrRecordNotFound
			}
			if s.svcCtx.Config.Auth.PasswordEmailRequired {
				binding, err := s.activeBinding(ctx, tx, user)
				if err != nil {
					return err
				}
				if binding == nil || binding.Email != email {
					return gorm.ErrRecordNotFound
				}
			} else if !s.svcCtx.Config.Auth.UsesEmailAccount() || user.Account != email || user.Email != email {
				return gorm.ErrRecordNotFound
			}
			// 返回写入结果以提交错码次数，外层统一报告凭证无效。
			return tx.Model(&model.EmailFlow{}).Where(emailKey(key)).Where("tenant_id = ? AND purpose = ? AND digest = ? AND attempts < 5", tenantID, passwordResetPurpose, flow.Digest).
				UpdateColumn("attempts", gorm.Expr("attempts + 1")).Error
		})
		if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, passwordResetUnavailable(ctx)
		}
		return nil, invalidPasswordReset(ctx)
	}

	var preUser model.User
	err = db.Where("tenant_id = ? AND id = ? AND status = 1 AND is_deleted = 0", tenantID, pending.UserID).First(&preUser).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, invalidPasswordReset(ctx)
	}
	if err != nil {
		return nil, passwordResetUnavailable(ctx)
	}
	if preUser.EmailRevision != pending.Revision || !hmac.Equal([]byte(pending.PasswordDigest), []byte(s.emailHash("password", preUser.Password))) {
		return nil, invalidPasswordReset(ctx)
	}

	hash, err := model.HashPassword(password)
	if err != nil {
		return nil, passwordResetUnavailable(ctx)
	}

	var resetAccount string
	var resetUserID int64
	err = db.Transaction(func(tx *gorm.DB) error {
		user, owner, err := lockSessionOwner(ctx, tx, tenantID, pending.UserID.Int64())
		if err != nil {
			return err
		}
		if owner.Status != 1 || owner.IsDeleted != 0 || user.Status != 1 || user.IsDeleted != 0 {
			return gorm.ErrRecordNotFound
		}
		if user.SecurityRevision != preUser.SecurityRevision || user.EmailRevision != preUser.EmailRevision || user.Password != preUser.Password {
			return gorm.ErrRecordNotFound
		}
		var flow model.EmailFlow
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where(emailKey(key)).Where("tenant_id = ? AND user_id = ? AND purpose = ?", tenantID, user.ID, passwordResetPurpose).
			First(&flow).Error; err != nil {
			return err
		}
		if flow.Digest != pending.Digest || flow.Revision != pending.Revision ||
			flow.Email != email || flow.Revision != user.EmailRevision || flow.ExpiresAt <= time.Now().Unix() ||
			flow.Attempts >= 5 || !hmac.Equal([]byte(flow.PasswordDigest), []byte(s.emailHash("password", user.Password))) {
			return gorm.ErrRecordNotFound
		}
		if s.svcCtx.Config.Auth.PasswordEmailRequired {
			binding, err := s.activeBinding(ctx, tx, user)
			if err != nil {
				return err
			}
			if binding == nil || binding.Email != email {
				return gorm.ErrRecordNotFound
			}
		} else if !s.svcCtx.Config.Auth.UsesEmailAccount() || user.Account != email || user.Email != email {
			return gorm.ErrRecordNotFound
		}
		if err := applyPasswordReset(ctx, tx, user, &flow, hash); err != nil {
			return err
		}
		resetAccount = user.Account
		resetUserID = user.ID.Int64()
		return nil
	})
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, passwordResetUnavailable(ctx)
	}
	if err != nil || resetAccount == "" {
		return nil, invalidPasswordReset(ctx)
	}
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	NewTokenLogic(cleanup, s.svcCtx).GetLoginProtector().ClearFailures(cleanup, tenantID, resetAccount)
	s.svcCtx.PublishSessionRevoked(cleanup, tenantID, resetUserID, "", "password_reset")
	return &authv1.ConfirmPasswordResetResponse{Reset_: true}, nil
}

func applyPasswordReset(ctx context.Context, tx *gorm.DB, user *model.User, flow *model.EmailFlow, hash string) error {
	now := time.Now()
	tx = tx.WithContext(ctx)
	consumed := tx.Where(emailKey(flow.Key)).Where("tenant_id = ? AND purpose = ? AND digest = ? AND attempts < 5 AND expires_at > ?",
		user.TenantID, passwordResetPurpose, flow.Digest, now.Unix()).Delete(&model.EmailFlow{})
	if consumed.Error != nil {
		return consumed.Error
	}
	if consumed.RowsAffected != 1 {
		return gorm.ErrRecordNotFound
	}
	updated := tx.Model(&model.User{}).Where("tenant_id = ? AND id = ? AND status = 1 AND is_deleted = 0", user.TenantID, user.ID).
		UpdateColumns(map[string]any{"password": hash, "security_revision": gorm.Expr("security_revision + 1"), "update_user": 0, "update_time": now})
	if updated.Error != nil {
		return updated.Error
	}
	if updated.RowsAffected != 1 {
		return gorm.ErrRecordNotFound
	}
	if err := tx.Model(&model.BrowserSession{}).Where("owner_tenant = ? AND user_id = ? AND revoked_at = 0", user.TenantID, user.ID).
		UpdateColumn("revoked_at", now.Unix()).Error; err != nil {
		return err
	}
	if err := tx.Where("tenant_id = ? AND user_id = ?", user.TenantID, user.ID).Delete(&model.EmailFlow{}).Error; err != nil {
		return err
	}
	return tx.Where("tenant_id = ? AND user_id = ?", user.TenantID, user.ID).Delete(&model.EmailCode{}).Error
}
