// Package logic 实现注册字段查重与注册专用邮箱验证。
package logic

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"time"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	pkgcaptcha "github.com/go-blade/pkg/captcha"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	authmail "github.com/go-blade/services/auth/internal/mail"
	"github.com/go-blade/services/auth/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

func (l *RegisterLogic) registrationContext(ctx context.Context, raw string) (context.Context, error) {
	id := strings.TrimSpace(raw)
	if id == "" {
		id = tenant.FromTenant(ctx)
	}
	if len(id) > 12 {
		return nil, xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, "租户ID长度不能超过12位", "Tenant ID must be at most 12 characters long")
	}
	cfg, err := l.GetRegisterConfig(id)
	if err != nil {
		return nil, err
	}
	if !cfg.Enabled {
		return nil, xerr.NewLocalizedCodeError(ctx, xerr.Forbidden, "当前租户未开放自助注册", "Self-registration is disabled for this tenant")
	}
	return tenant.WithTenant(ctx, cfg.DefaultTenantID), nil
}

func registrationAccount(raw string) (string, error) {
	account := strings.TrimSpace(raw)
	if len(account) < DefaultRegisterAccountMinLen || len(account) > DefaultRegisterAccountMaxLen || !registerAccountPattern.MatchString(account) {
		return "", xerr.NewCodeError(xerr.RequestParamError, "账号需为4-32位字母、数字、点、下划线或短横线")
	}
	return account, nil
}

func (l *RegisterLogic) registrationIdentity(raw, email string) (string, error) {
	if l.svcCtx.Config.Auth.UsesEmailAccount() {
		return email, nil
	}
	return registrationAccount(raw)
}

// emailIdentityAvailable 只返回全站邮箱占用状态，包括迁移期间仍有效的旧登录邮箱。
func emailIdentityAvailable(ctx context.Context, db *gorm.DB, email string, exceptUserID int64) (bool, error) {
	var taken bool
	err := db.WithContext(ctx).Raw(`SELECT EXISTS (
		SELECT 1 FROM blade_user u WHERE u.is_deleted = 0 AND u.id <> ?
		AND (LOWER(TRIM(u.email)) = ? OR LOWER(TRIM(u.account)) = ?)
		UNION ALL
		SELECT 1 FROM blade_auth_email_binding b JOIN blade_user u ON u.id = b.user_id AND u.tenant_id = b.tenant_id
		WHERE b.email = ? AND u.is_deleted = 0 AND u.id <> ? AND u.email_revision = b.profile_revision
	)`, exceptUserID, email, email, email, exceptUserID).Scan(&taken).Error
	return !taken, err
}

func registrationAvailable(ctx context.Context, db *gorm.DB, field, value string) (bool, error) {
	var count int64
	query := db.WithContext(ctx).Model(&model.User{}).Where("tenant_id = ? AND is_deleted = 0", tenant.FromTenant(ctx))
	if field == "account" {
		if err := query.Where("LOWER(TRIM(account)) = ?", strings.ToLower(value)).Count(&count).Error; err != nil {
			return false, err
		}
		return count == 0, nil
	}
	if err := query.Where("LOWER(TRIM(email)) = ?", value).Count(&count).Error; err != nil {
		return false, err
	}
	if count > 0 {
		return false, nil
	}
	// 资料邮箱与登录身份分开存储，检查有效绑定，不能让历史失效绑定永久占用地址。
	err := db.WithContext(ctx).Table("blade_auth_email_binding AS b").
		Joins("JOIN blade_user AS u ON u.id = b.user_id AND u.tenant_id = b.tenant_id").
		Where("b.tenant_id = ? AND b.email = ? AND u.is_deleted = 0 AND u.email_revision = b.profile_revision", tenant.FromTenant(ctx), value).
		Count(&count).Error
	return count == 0, err
}

// CheckRegistration 仅为开放注册的租户返回规范化字段的可用性。
func (l *RegisterLogic) CheckRegistration(ctx context.Context, req *authv1.CheckRegistrationRequest) (*authv1.CheckRegistrationResponse, error) {
	if req == nil {
		return nil, xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, "请求不能为空", "A request is required")
	}
	ctx, err := l.registrationContext(ctx, req.TenantId)
	if err != nil {
		return nil, err
	}
	value := ""
	switch req.Field {
	case "account":
		if l.svcCtx.Config.Auth.UsesEmailAccount() {
			value, err = normalizeEmail(req.Value)
		} else {
			value, err = registrationAccount(req.Value)
		}
	case "email":
		value, err = normalizeEmail(req.Value)
	default:
		return nil, xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, "仅支持账号或邮箱检查", "Only an account name or email address can be checked")
	}
	if err != nil {
		return nil, err
	}
	if err = l.registrationCheckRate(ctx, req.ClientIp); err != nil {
		return nil, err
	}
	available, err := l.registrationAvailable(ctx, l.svcCtx.DB, req.Field, value)
	if err != nil {
		return nil, xerr.NewErrMsg("暂时无法检查，请稍后重试")
	}
	return &authv1.CheckRegistrationResponse{Available: available}, nil
}

func (l *RegisterLogic) registrationCheckRate(ctx context.Context, ip string) error {
	if ip == "" || len(ip) > 100 {
		return xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, "缺少可信客户端IP", "A trusted client IP address is required")
	}
	// 与发信限频隔离，正常填写表单不会消耗验证码发送额度。
	now := time.Now().Unix()
	e := NewEmailLogic(l.svcCtx)
	for _, limit := range []struct {
		key     string
		maximum int64
	}{
		{e.emailHash("registration-check", tenant.FromTenant(ctx), ip), 30},
		{e.emailHash("registration-check", tenant.FromTenant(ctx)), 300},
	} {
		row := model.EmailRate{Key: limit.key, TenantID: tenant.FromTenant(ctx), Count: 1, ExpiresAt: now + 60}
		err := l.svcCtx.DB.WithContext(ctx).Clauses(emailRateUpsert(now, row.ExpiresAt)).Create(&row).Error
		if err != nil {
			return xerr.NewErrMsg("查重服务暂不可用")
		}
		if err = l.svcCtx.DB.WithContext(ctx).Where(emailKey(limit.key)).First(&row).Error; err != nil {
			return xerr.NewErrMsg("查重服务暂不可用")
		}
		if row.Count > limit.maximum {
			return xerr.NewLocalizedCodeError(ctx, xerr.TooManyRequests, "检查过于频繁，请稍后重试", "Too many checks. Please try again later.")
		}
	}
	return nil
}

// SendRegistrationCode 校验注册策略、图形码和字段唯一性后发出注册专用验证码。
func (l *RegisterLogic) SendRegistrationCode(ctx context.Context, req *authv1.SendRegistrationCodeRequest) (*authv1.EmailCodeResponse, error) {
	if req == nil {
		return nil, xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, "请求不能为空", "A request is required")
	}
	ctx, err := l.registrationContext(ctx, req.TenantId)
	if err != nil {
		return nil, err
	}
	e := NewEmailLogic(l.svcCtx)
	if err = e.emailReady(ctx); err != nil {
		return nil, err
	}
	if err = e.emailAttemptRate(ctx, req.ClientIp); err != nil {
		return nil, err
	}
	pass, err := pkgcaptcha.VerifyCaptcha(ctx, req.CaptchaKey, req.CaptchaCode, true)
	if err != nil || !pass {
		return nil, xerr.NewLocalizedCodeError(ctx, xerr.CaptchaError, "图形验证码错误或已失效", "The CAPTCHA code is invalid or has expired")
	}
	email, err := normalizeEmail(req.Email)
	if err != nil {
		return nil, err
	}
	account, err := l.registrationIdentity(req.Account, email)
	if err != nil {
		return nil, err
	}
	if err = l.checkRegistrationIdentity(ctx, l.svcCtx.DB, account, email); err != nil {
		return nil, err
	}
	if err = e.emailRecipientRate(ctx, email, time.Now().Unix()); err != nil {
		return nil, err
	}
	token, err := randomFlowToken()
	if err != nil {
		return nil, xerr.NewErrMsg("生成注册验证失败")
	}
	number, err := rand.Int(rand.Reader, big.NewInt(1000000))
	if err != nil {
		return nil, xerr.NewErrMsg("生成验证码失败")
	}
	code := fmt.Sprintf("%06d", number.Int64())
	key := e.emailHash(tenant.FromTenant(ctx), "register", strings.ToLower(account), email)
	row := model.EmailCode{Key: key, TenantID: tenant.FromTenant(ctx), Nonce: e.emailHash(token), ExpiresAt: time.Now().Add(5 * time.Minute).Unix()}
	row.Digest = e.emailHash(key, row.Nonce, code)
	if err = l.svcCtx.DB.WithContext(ctx).Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "key"}}, DoUpdates: clause.AssignmentColumns([]string{"nonce", "digest", "expires_at", "attempts"})}).Create(&row).Error; err != nil {
		return nil, xerr.NewErrMsg("验证码存储不可用")
	}
	failed := func(cleanup context.Context) {
		_ = l.svcCtx.DB.WithContext(tenant.WithTenant(cleanup, row.TenantID)).Where(emailKey(key)).Where("nonce = ?", row.Nonce).Delete(&model.EmailCode{}).Error
	}
	delivery := authmail.Delivery{To: email, Code: code, Purpose: authmail.PurposeRegister, Failed: failed}
	if l.svcCtx.MailQueue != nil {
		err = l.svcCtx.MailQueue.Submit(ctx, delivery)
	} else {
		sendCtx, cancel := context.WithTimeout(ctx, authmail.DeliveryTimeout)
		err = authmail.SendWithPurpose(sendCtx, e.mailSender(), email, code, delivery.Purpose)
		cancel()
	}
	if err != nil {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		failed(cleanup)
		return nil, status.Error(codes.Unavailable, "邮件发送暂不可用，请稍后重试")
	}
	return &authv1.EmailCodeResponse{Accepted: true, Transaction: token, RetryAfterSeconds: emailRecipientWindowSeconds}, nil
}

func registrationConflict(field string) error {
	if field == "account" {
		return xerr.NewCodeError(xerr.DataAlreadyExist, "账号已被使用")
	}
	return xerr.NewCodeError(xerr.DataAlreadyExist, "邮箱已被使用")
}

func (l *RegisterLogic) registrationAvailable(ctx context.Context, db *gorm.DB, field, value string) (bool, error) {
	if l.svcCtx.Config.Auth.UsesEmailAccount() {
		return emailIdentityAvailable(ctx, db, value, 0)
	}
	return registrationAvailable(ctx, db, field, value)
}

func (l *RegisterLogic) checkRegistrationIdentity(ctx context.Context, db *gorm.DB, account, email string) error {
	if !l.svcCtx.Config.Auth.UsesEmailAccount() {
		available, err := registrationAvailable(ctx, db, "account", account)
		if err != nil {
			return xerr.NewErrMsg("暂时无法检查注册信息")
		}
		if !available {
			return registrationConflict("account")
		}
	}
	available, err := l.registrationAvailable(ctx, db, "email", email)
	if err != nil {
		return xerr.NewErrMsg("暂时无法检查注册信息")
	}
	if !available {
		return registrationConflict("email")
	}
	return nil
}

func (l *RegisterLogic) createVerifiedRegistration(ctx context.Context, user *model.User, email, code, token string) error {
	e := NewEmailLogic(l.svcCtx)
	key := e.emailHash(user.TenantID, "register", strings.ToLower(user.Account), email)
	invalid := xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, "邮箱验证码错误或已失效，请重新验证", "The email verification code is invalid or has expired. Verify your email again.")
	var verificationErr error
	err := l.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var row model.EmailCode
		err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where(emailKey(key)).First(&row).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return invalid
		}
		if err != nil {
			return err
		}
		if len(token) != 64 || !hmac.Equal([]byte(row.Nonce), []byte(e.emailHash(token))) || row.ExpiresAt <= time.Now().Unix() || row.Attempts >= 5 {
			return invalid
		}
		if len(code) != 6 || !hmac.Equal([]byte(row.Digest), []byte(e.emailHash(key, row.Nonce, code))) {
			verificationErr = invalid
			return tx.Model(&model.EmailCode{}).Where(emailKey(key)).Where("nonce = ?", row.Nonce).UpdateColumn("attempts", gorm.Expr("attempts + 1")).Error
		}
		if err := l.checkRegistrationIdentity(ctx, tx, user.Account, email); err != nil {
			return err
		}
		// 带摘要和次数的删除保证SQLite等无行锁实现也只有一个事务能消费。
		result := tx.Where(emailKey(key)).Where("nonce = ? AND attempts = ?", row.Nonce, row.Attempts).Delete(&model.EmailCode{})
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return invalid
		}
		if err = tx.Create(user).Error; err != nil {
			return registrationWriteError(err)
		}
		return e.bindFlowEmail(ctx, tx, user, email)
	})
	if err != nil {
		return err
	}
	return verificationErr
}

func registrationWriteError(err error) error {
	if registrationUniqueError(err) {
		if key := database.DuplicateKeyName(err); strings.HasPrefix(key, "uk_user_active_email") ||
			(key == "" && strings.Contains(strings.ToLower(err.Error()), "unique constraint failed: blade_user.email")) {
			return registrationConflict("email")
		}
		return registrationConflict("account")
	}
	return xerr.NewErrMsg("创建注册账号失败")
}

func registrationUniqueError(err error) bool {
	return database.ClassifyError(err) == database.ErrorDuplicateKey
}
