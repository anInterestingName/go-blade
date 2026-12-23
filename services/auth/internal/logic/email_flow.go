// Package logic 以共享事务统一邮箱联合认证与首次安全绑定。
package logic

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"time"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	pkgcaptcha "github.com/go-blade/pkg/captcha"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/auth/internal/mail"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/go-blade/services/auth/internal/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const emailFlowLifetimeSeconds = 5 * 60

func flowInvalid(ctx context.Context) error {
	return status.Error(codes.InvalidArgument, i18n.Text(ctx, "认证信息错误或已失效，请重新获取验证码", "The verification details are invalid or have expired. Request a new code."))
}

// passwordUser 在租户内解析账号或有效邮箱，并以规范账号累计失败次数。
func (s *EmailLogic) passwordUser(ctx context.Context, db *gorm.DB, account, password string) (*model.User, error) {
	account = strings.TrimSpace(account)
	if account == "" || len(account) > 254 || password == "" || len(password) > 72 {
		return nil, flowInvalid(ctx)
	}
	t := tenant.FromTenant(ctx)
	var accountUsers []model.User
	if err := db.WithContext(ctx).
		Where("tenant_id = ? AND is_deleted = 0 AND account = ?", t, account).
		Limit(2).
		Find(&accountUsers).Error; err != nil {
		return nil, status.Error(codes.Unavailable, "认证数据源不可用")
	}
	if len(accountUsers) > 1 {
		return nil, flowInvalid(ctx)
	}

	// 邮箱只从经过验证且资料修订有效的身份表解析，并拆分 OR 为独立索引查找，仍严格拒绝多账号歧义。
	var bindings []model.EmailBinding
	if err := db.WithContext(ctx).
		Select("user_id", "profile_revision").
		Where("tenant_id = ? AND email = ?", t, strings.ToLower(account)).
		Limit(2).
		Find(&bindings).Error; err != nil {
		return nil, status.Error(codes.Unavailable, "认证数据源不可用")
	}

	matchedByID := make(map[snowflake.ID]model.User, len(accountUsers)+len(bindings))
	for _, user := range accountUsers {
		matchedByID[user.ID] = user
	}
	for _, b := range bindings {
		if existing, ok := matchedByID[b.UserID]; ok && existing.EmailRevision == b.ProfileRevision {
			continue
		}
		var emailUser model.User
		err := db.WithContext(ctx).
			Where("tenant_id = ? AND id = ? AND is_deleted = 0 AND email_revision = ?", t, b.UserID, b.ProfileRevision).
			Take(&emailUser).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			continue
		}
		if err != nil {
			return nil, status.Error(codes.Unavailable, "认证数据源不可用")
		}
		matchedByID[emailUser.ID] = emailUser
		if len(matchedByID) > 1 {
			return nil, flowInvalid(ctx)
		}
	}
	if len(matchedByID) != 1 {
		return nil, flowInvalid(ctx)
	}
	var u model.User
	for _, item := range matchedByID {
		u = item
	}
	p := NewTokenLogic(ctx, s.svcCtx).GetLoginProtector()
	policy := p.resolvePolicy(ctx, t)
	if u.Status != 1 || p.isLockedWithPolicy(ctx, t, u.Account, policy) {
		return nil, flowInvalid(ctx)
	}
	if !u.CheckPassword(password) {
		p.recordFailureWithPolicy(ctx, t, u.Account, policy)
		return nil, flowInvalid(ctx)
	}
	// 只有整个联合认证成功后才清除密码失败计数。
	return &u, nil
}

func (s *EmailLogic) activeBinding(ctx context.Context, db *gorm.DB, u *model.User) (*model.EmailBinding, error) {
	var b model.EmailBinding
	err := db.WithContext(ctx).Where("tenant_id = ? AND user_id = ? AND profile_revision = ?", u.TenantID, u.ID, u.EmailRevision).First(&b).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	return &b, err
}

func (s *EmailLogic) canEnroll(ctx context.Context, db *gorm.DB, u *model.User) (bool, error) {
	var count int64
	if err := db.WithContext(ctx).Model(&model.EmailBinding{}).Where("tenant_id = ? AND user_id = ?", u.TenantID, u.ID).Count(&count).Error; err != nil {
		return false, err
	}
	// 历史绑定失效不是首次绑定，必须经过受控恢复。
	if count == 0 && u.EmailRevision == 0 {
		return true, nil
	}
	var grant model.EmailRecovery
	err := db.WithContext(ctx).Where("tenant_id = ? AND user_id = ? AND revision = ? AND expires_at > ?", u.TenantID, u.ID, u.EmailRevision, time.Now().Unix()).Order("id desc").First(&grant).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if grant.ActorID > 0 {
		admin, err := emailAdminTarget(ctx, db, u)
		if err != nil {
			return false, err
		}
		if admin {
			return false, nil
		}
	}
	return true, nil
}

func randomFlowToken() (string, error) {
	value := make([]byte, 32)
	if _, err := rand.Read(value); err != nil {
		return "", err
	}
	return hex.EncodeToString(value), nil
}

func (s *EmailLogic) newFlow(ctx context.Context, u *model.User, purpose, email, challenge string, issuedAt int64) (*model.EmailFlow, string, string, error) {
	token, err := randomFlowToken()
	if err != nil {
		return nil, "", "", err
	}
	n, err := rand.Int(rand.Reader, big.NewInt(1000000))
	if err != nil {
		return nil, "", "", err
	}
	code := fmt.Sprintf("%06d", n.Int64())
	row := &model.EmailFlow{Key: s.emailHash("flow", token), Slot: s.emailHash(u.TenantID, u.ID.String(), purpose, challenge), TenantID: u.TenantID, UserID: u.ID, Purpose: purpose, Email: email, Revision: u.EmailRevision, PasswordDigest: s.emailHash("password", u.Password), Challenge: challenge, ExpiresAt: issuedAt + emailFlowLifetimeSeconds}
	row.Digest = s.emailHash(row.Key, code)
	return row, token, code, nil
}

func (s *EmailLogic) storeFlow(ctx context.Context, db *gorm.DB, row *model.EmailFlow) error {
	return db.WithContext(ctx).Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "slot"}}, DoUpdates: clause.AssignmentColumns([]string{"key", "email", "revision", "password_digest", "digest", "expires_at", "attempts"})}).Create(row).Error
}

func flowMailPurpose(flowPurpose string) string {
	switch flowPurpose {
	case "login":
		return mail.PurposeLogin
	case "enroll", "bind", "bind_source", "bind_target":
		return mail.PurposeBindEmail
	case passwordResetPurpose:
		return mail.PurposePasswordReset
	default:
		return flowPurpose
	}
}

func (s *EmailLogic) deliverFlow(ctx context.Context, row *model.EmailFlow, to, code string) error {
	failure := func(cleanup context.Context) {
		cleanup = tenant.WithTenant(cleanup, row.TenantID)
		_ = s.svcCtx.DB.WithContext(cleanup).Where(emailKey(row.Key)).Where("tenant_id = ?", row.TenantID).Delete(&model.EmailFlow{}).Error
		logger.Component("auth.email_flow").Error(cleanup, "email verification delivery failed",
			logger.Event("auth.email_flow.delivery.failed"),
		)
	}
	deliveryCtx := tenant.WithTenant(ctx, row.TenantID)
	delivery := mail.Delivery{To: to, Code: code, Purpose: flowMailPurpose(row.Purpose), Failed: failure}
	if s.svcCtx.MailQueue != nil {
		if s.svcCtx.MailQueue.Submit(deliveryCtx, delivery) == nil {
			return nil
		}
	} else {
		send, cancel := context.WithTimeout(deliveryCtx, mail.DeliveryTimeout)
		err := mail.SendWithPurpose(send, s.mailSender(), to, code, delivery.Purpose)
		cancel()
		if err == nil {
			return nil
		}
	}
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	failure(cleanup)
	return status.Error(codes.Unavailable, "邮件发送暂不可用，请稍后重试")
}

func (s *EmailLogic) sendFlow(ctx context.Context, req *authv1.SendEmailCodeRequest) (*authv1.EmailCodeResponse, error) {
	if err := s.emailReady(ctx); err != nil {
		return nil, err
	}
	if req == nil || (req.Purpose != "login" && req.Purpose != "enroll" && req.Purpose != "bind") {
		return nil, flowInvalid(ctx)
	}
	if req.Transaction != "" && (len(req.Transaction) != 64 || req.Purpose == "bind") {
		return nil, flowInvalid(ctx)
	}
	pass, err := pkgcaptcha.VerifyCaptcha(ctx, req.CaptchaKey, req.CaptchaCode, true)
	if err != nil {
		return nil, status.Error(codes.Unavailable, "图形验证码服务不可用")
	}
	if !pass {
		return nil, xerr.ToGrpcError(xerr.NewLocalizedCodeError(ctx, xerr.CaptchaError, "图形验证码错误或已使用", "The CAPTCHA code is invalid or has already been used"))
	}
	identifier := req.Account
	if identifier == "" {
		identifier = req.Email
	}
	if req.Purpose == "bind" {
		c, err := jwt.RequireTenantClaims(ctx)
		if err != nil {
			return nil, err
		}
		var u model.User
		if err := s.svcCtx.DB.WithContext(ctx).Where("tenant_id = ? AND id = ?", c.TenantID, c.UserID).First(&u).Error; err != nil {
			return nil, flowInvalid(ctx)
		}
		identifier = u.Account
	}
	if err := s.emailAttemptRate(ctx, req.ClientIp); err != nil {
		return nil, err
	}
	u, err := s.passwordUser(ctx, s.svcCtx.DB, identifier, req.Password)
	if err != nil {
		if status.Code(err) == codes.Unavailable {
			return nil, err
		}
		return nil, xerr.ToGrpcError(xerr.NewLocalizedCodeError(ctx, xerr.PasswordError, "账号或密码错误，请重新输入", "Incorrect account or password. Try again."))
	}
	accepted := &authv1.EmailCodeResponse{Accepted: true, NextAction: "verify"}
	if req.Purpose == "enroll" {
		accepted.NextAction = "verify_target"
	}
	if len(req.LoginChallenge) > 8192 {
		return nil, flowInvalid(ctx)
	}
	challenge := ""
	if req.LoginChallenge != "" {
		if req.Purpose != "login" || s.svcCtx.HydraClient == nil {
			return nil, flowInvalid(ctx)
		}
		if _, err := s.svcCtx.HydraClient.GetLoginRequest(ctx, req.LoginChallenge); err != nil {
			return nil, flowInvalid(ctx)
		}
		challenge = s.emailHash("challenge", req.LoginChallenge)
	}
	binding, err := s.activeBinding(ctx, s.svcCtx.DB, u)
	if err != nil {
		return nil, status.Error(codes.Unavailable, "查询邮箱身份失败")
	}
	purpose, email, recipient := req.Purpose, "", ""
	if purpose == "login" {
		if binding == nil {
			allowed, err := s.canEnroll(ctx, s.svcCtx.DB, u)
			if err != nil {
				return nil, status.Error(codes.Unavailable, "查询绑定状态失败")
			}
			if allowed {
				accepted.NextAction = "enroll"
				return accepted, nil
			}
			return nil, status.Error(codes.PermissionDenied, i18n.Text(ctx, "登录邮箱不可用，请联系管理员恢复", "The sign-in email is unavailable. Contact your administrator."))
		}
		email, recipient = binding.Email, binding.Email
	} else {
		email, err = normalizeEmail(req.Email)
		if err != nil {
			return nil, err
		}
		if s.svcCtx.Config.Auth.UsesEmailAccount() {
			available, err := emailIdentityAvailable(ctx, s.svcCtx.DB, email, u.ID.Int64())
			if err != nil {
				return nil, status.Error(codes.Unavailable, "查询邮箱占用失败")
			}
			if !available {
				return nil, status.Error(codes.AlreadyExists, i18n.Text(ctx, "邮箱已被使用", "This email address is already in use"))
			}
		}
		recipient = email
		if purpose == "bind" && binding != nil {
			if email == binding.Email {
				return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "目标邮箱与当前登录邮箱相同", "Enter a different email address from the one you use to sign in"))
			}
			purpose, recipient = "bind_source", binding.Email
			accepted.NextAction = "verify_original"
		} else {
			allowed, err := s.canEnroll(ctx, s.svcCtx.DB, u)
			if err != nil {
				return nil, status.Error(codes.Unavailable, "查询绑定状态失败")
			}
			if !allowed {
				return nil, status.Error(codes.PermissionDenied, i18n.Text(ctx, "登录邮箱不可用，请联系管理员恢复", "The sign-in email is unavailable. Contact your administrator."))
			}
			purpose = "enroll"
			accepted.NextAction = "verify_target"
		}
	}
	if req.Transaction != "" {
		var pending model.EmailFlow
		db := s.svcCtx.DB.WithContext(ctx)
		if err := db.Where(emailKey(s.emailHash("flow", req.Transaction))).Where("tenant_id = ?", tenant.FromTenant(ctx)).First(&pending).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil, flowInvalid(ctx)
			}
			return nil, status.Error(codes.Unavailable, "查询认证事务失败")
		}
		if pending.UserID != u.ID || pending.Purpose != purpose || pending.Email != email ||
			pending.Revision != u.EmailRevision || pending.Challenge != challenge ||
			pending.ExpiresAt <= time.Now().Unix() || pending.Attempts >= 5 ||
			!hmac.Equal([]byte(pending.PasswordDigest), []byte(s.emailHash("password", u.Password))) {
			return nil, flowInvalid(ctx)
		}
		expiresAt, err := s.readEmailRecipientRateExpiresAt(ctx, db, tenant.FromTenant(ctx), recipient)
		if err != nil {
			return nil, status.Error(codes.Unavailable, "查询邮件发送窗口失败")
		}
		remaining := max(0, min(emailRecipientWindowSeconds, expiresAt-time.Now().Unix()))
		accepted.Transaction = req.Transaction
		accepted.Reused = true
		accepted.RetryAfterSeconds = int32(remaining)
		return accepted, nil
	}
	// 同一邮箱在账号别名之间共享发送窗口，不能通过切换账号/邮箱绕过。
	issuedAt := time.Now().Unix()
	if err := s.emailRecipientRate(ctx, recipient, issuedAt); err != nil {
		return nil, err
	}
	row, token, code, err := s.newFlow(ctx, u, purpose, email, challenge, issuedAt)
	if err != nil {
		return nil, status.Error(codes.Internal, "生成认证事务失败")
	}
	if err := s.storeFlow(ctx, s.svcCtx.DB, row); err != nil {
		return nil, status.Error(codes.Unavailable, "存储认证事务失败")
	}
	if err := s.deliverFlow(ctx, row, recipient, code); err != nil {
		return nil, err
	}
	accepted.Transaction = token
	accepted.RetryAfterSeconds = emailRecipientWindowSeconds
	return accepted, nil
}

func (s *EmailLogic) consumeFlow(ctx context.Context, req *authv1.VerifyEmailCodeRequest, challenge string) (*model.User, *authv1.EmailCodeResponse, error) {
	if err := s.emailReady(ctx); err != nil {
		return nil, nil, err
	}
	if req == nil || len(req.Transaction) != 64 || len(req.Code) != 6 || strings.Trim(req.Code, "0123456789") != "" {
		return nil, nil, flowInvalid(ctx)
	}
	key := s.emailHash("flow", req.Transaction)
	// 先定位事务持有者，再按用户、邮箱事务顺序加锁，与密码重置清理流程一致。
	var pending model.EmailFlow
	db := s.svcCtx.DB.WithContext(ctx)
	if err := db.Where(emailKey(key)).Where("tenant_id = ? AND purpose <> ?", tenant.FromTenant(ctx), passwordResetPurpose).
		First(&pending).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, nil, flowInvalid(ctx)
		}
		return nil, nil, status.Error(codes.Unavailable, "认证暂不可用，请重试")
	}
	expectedPurpose := func(rowPurpose string) bool {
		return req.Purpose == "login" && rowPurpose == "login" ||
			req.Purpose == "enroll" && rowPurpose == "enroll" ||
			req.Purpose == "bind" && (rowPurpose == "enroll" || rowPurpose == "bind_source" || rowPurpose == "bind_target")
	}
	if !expectedPurpose(pending.Purpose) || pending.Challenge != challenge || pending.ExpiresAt <= time.Now().Unix() || pending.Attempts >= 5 {
		return nil, nil, flowInvalid(ctx)
	}
	if req.Purpose == "bind" {
		c := jwt.FromClaims(ctx)
		if c == nil || c.TenantID != pending.TenantID || c.UserID != pending.UserID.Int64() {
			return nil, nil, flowInvalid(ctx)
		}
	}
	var preUser model.User
	if err := db.Where("tenant_id = ? AND id = ? AND is_deleted = 0 AND status = 1", tenant.FromTenant(ctx), pending.UserID).
		First(&preUser).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, nil, flowInvalid(ctx)
		}
		return nil, nil, status.Error(codes.Unavailable, "认证暂不可用，请重试")
	}
	if preUser.EmailRevision != pending.Revision || !hmac.Equal([]byte(pending.PasswordDigest), []byte(s.emailHash("password", preUser.Password))) {
		return nil, nil, flowInvalid(ctx)
	}
	p := NewTokenLogic(ctx, s.svcCtx).GetLoginProtector()
	policy := p.resolvePolicy(ctx, preUser.TenantID)
	if p.isLockedWithPolicy(ctx, preUser.TenantID, preUser.Account, policy) {
		return nil, nil, flowInvalid(ctx)
	}
	// 登录提交仍在事务外解析当前账号，防止拿另一用户的事务与验证码交换身份，并避免在行锁内执行 bcrypt 与 Redis/gRPC 校验。
	identityValid := true
	if req.Purpose != "bind" {
		resolved, err := s.passwordUser(ctx, db, req.Account, req.Password)
		if status.Code(err) == codes.Unavailable {
			return nil, nil, err
		}
		identityValid = err == nil && resolved.ID == preUser.ID
	} else if !preUser.CheckPassword(req.Password) {
		p.recordFailureWithPolicy(ctx, preUser.TenantID, preUser.Account, policy)
		identityValid = false
	}

	var user *model.User
	var next *model.EmailFlow
	var recipient, code string
	var releaseRateKey string
	var releaseWindowExpiresAt int64
	boundEmail := false
	out := &authv1.EmailCodeResponse{Accepted: true, NextAction: "login"}
	valid := false
	err := db.Transaction(func(tx *gorm.DB) error {
		var u model.User
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("tenant_id = ? AND id = ? AND is_deleted = 0 AND status = 1", tenant.FromTenant(ctx), pending.UserID).First(&u).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil
			}
			return err
		}
		var row model.EmailFlow
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where(emailKey(key)).Where("tenant_id = ? AND user_id = ?", u.TenantID, u.ID).First(&row).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil
			}
			return err
		}
		if !expectedPurpose(row.Purpose) || row.Challenge != challenge || row.ExpiresAt <= time.Now().Unix() || row.Attempts >= 5 {
			return nil
		}
		if req.Purpose == "bind" {
			c := jwt.FromClaims(ctx)
			if c == nil || c.TenantID != row.TenantID || c.UserID != row.UserID.Int64() {
				return nil
			}
		}
		if u.EmailRevision != row.Revision || !hmac.Equal([]byte(row.PasswordDigest), []byte(s.emailHash("password", u.Password))) {
			return nil
		}
		// 复核事务外校验期间密码、修订号与流程快照未发生并发漂移。
		if u.SecurityRevision != preUser.SecurityRevision || u.EmailRevision != preUser.EmailRevision ||
			!hmac.Equal([]byte(s.emailHash("password", u.Password)), []byte(s.emailHash("password", preUser.Password))) ||
			row.Digest != pending.Digest || row.Revision != pending.Revision {
			return nil
		}
		if !identityValid || !hmac.Equal([]byte(row.Digest), []byte(s.emailHash(key, req.Code))) {
			return tx.Model(&model.EmailFlow{}).Where(emailKey(row.Key)).Where("tenant_id = ?", row.TenantID).UpdateColumn("attempts", gorm.Expr("attempts + 1")).Error
		}
		binding, err := s.activeBinding(ctx, tx, &u)
		if err != nil {
			return err
		}
		if row.Purpose == "login" && (binding == nil || binding.Email != row.Email) {
			return nil
		}
		if row.Purpose == "enroll" {
			allowed, err := s.canEnroll(ctx, tx, &u)
			if err != nil {
				return err
			}
			if !allowed {
				return nil
			}
		}
		if (row.Purpose == "bind_source" || row.Purpose == "bind_target") && binding == nil {
			return nil
		}
		deleted := tx.Where(emailKey(row.Key)).Where("tenant_id = ? AND digest = ? AND attempts < 5 AND expires_at > ?", row.TenantID, row.Digest, time.Now().Unix()).Delete(&model.EmailFlow{})
		if deleted.Error != nil {
			return deleted.Error
		}
		if deleted.RowsAffected != 1 {
			return nil
		}
		if row.Purpose == "bind_source" {
			next, out.Transaction, code, err = s.newFlow(ctx, &u, "bind_target", row.Email, "", time.Now().Unix())
			if err != nil {
				return err
			}
			if err := s.storeFlow(ctx, tx, next); err != nil {
				return err
			}
			recipient, out.NextAction = row.Email, "verify_target"
		} else if row.Purpose != "login" {
			if err := s.bindFlowEmail(ctx, tx, &u, row.Email); err != nil {
				return err
			}
			boundEmail = true
			if row.Purpose == "enroll" {
				// 绑定码与发送窗口使用同一签发时间。仅释放这次绑定占用的窗口，保留后续发信的窗口。
				windowExpiresAt := row.ExpiresAt - emailFlowLifetimeSeconds + emailRecipientWindowSeconds
				key := s.emailHash(row.TenantID, "email", row.Email)
				if s.svcCtx != nil && s.svcCtx.Redis != nil {
					releaseRateKey = key
					releaseWindowExpiresAt = windowExpiresAt
				} else if err := tx.Where(emailKey(key)).Where("tenant_id = ? AND expires_at = ?", row.TenantID, windowExpiresAt).Delete(&model.EmailRate{}).Error; err != nil {
					return err
				}
			}
		}
		valid, user = true, &u
		return nil
	})
	if err != nil {
		if status.Code(err) != codes.Unknown {
			return nil, nil, err
		}
		return nil, nil, status.Error(codes.Unavailable, "认证暂不可用，请重试")
	}
	if !valid {
		return nil, nil, flowInvalid(ctx)
	}
	if boundEmail && user != nil && s.svcCtx != nil {
		s.svcCtx.InvalidateUserAuthCaches(ctx, user.TenantID, user.ID.Int64())
		if s.svcCtx.Config.Auth.UsesEmailAccount() {
			s.svcCtx.PublishSessionRevoked(ctx, user.TenantID, user.ID.Int64(), "", "email_changed")
		}
	}
	if releaseRateKey != "" {
		relCtx, relCancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		if relErr := s.releaseEmailRecipientRate(relCtx, releaseRateKey, releaseWindowExpiresAt); relErr != nil {
			logger.Component("auth.email_flow").Warn(ctx, "release email recipient rate window failed",
				logger.Event("auth.email_flow.rate_release.failed"),
				logger.Err(relErr),
			)
		}
		relCancel()
	}
	if next != nil {
		// 第二阶段实际收件人也使用共享邮箱窗口；不重复累计IP和租户窗口。
		if err := s.emailRecipientRate(ctx, recipient, time.Now().Unix()); err != nil {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			defer cancel()
			_ = s.svcCtx.DB.WithContext(cleanup).Where(emailKey(next.Key)).Where("tenant_id = ?", next.TenantID).Delete(&model.EmailFlow{}).Error
			return nil, nil, err
		}
		if err := s.deliverFlow(ctx, next, recipient, code); err != nil {
			return nil, nil, err
		}
	}
	return user, out, nil
}

func (s *EmailLogic) bindFlowEmail(ctx context.Context, tx *gorm.DB, u *model.User, email string) error {
	var owner model.EmailBinding
	err := tx.Where("tenant_id = ? AND email = ?", u.TenantID, email).First(&owner).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return err
	}
	if err == nil && owner.UserID != u.ID {
		var count int64
		if err := tx.Model(&model.User{}).Where("tenant_id = ? AND id = ? AND is_deleted = 0 AND email_revision = ?", u.TenantID, owner.UserID, owner.ProfileRevision).Count(&count).Error; err != nil {
			return err
		}
		if count > 0 {
			return status.Error(codes.AlreadyExists, i18n.Text(ctx, "邮箱已被其他账号绑定", "This email address is linked to another account"))
		}
		if err := tx.Delete(&owner).Error; err != nil {
			return err
		}
	}
	query := tx.Model(&model.User{}).Where("tenant_id = ? AND id = ? AND is_deleted = 0 AND email_revision = ? AND password = ?", u.TenantID, u.ID, u.EmailRevision, u.Password)
	updates := map[string]any{"email_revision": gorm.Expr("email_revision + 1")}
	if s.svcCtx.Config.Auth.UsesEmailAccount() && (u.Account != email || u.Email != email) {
		available, err := emailIdentityAvailable(ctx, tx, email, u.ID.Int64())
		if err != nil {
			return err
		}
		if !available {
			return status.Error(codes.AlreadyExists, i18n.Text(ctx, "邮箱已被使用", "This email address is already in use"))
		}
		updates["account"] = email
		updates["email"] = email
		updates["security_revision"] = gorm.Expr("security_revision + 1")
	}
	updated := query.Updates(updates)
	if updated.Error != nil {
		if _, changesAccount := updates["account"]; changesAccount && registrationUniqueError(updated.Error) {
			return status.Error(codes.AlreadyExists, i18n.Text(ctx, "邮箱已被使用", "This email address is already in use"))
		}
		return updated.Error
	}
	if updated.RowsAffected != 1 {
		return flowInvalid(ctx)
	}
	if err := tx.Where("tenant_id = ? AND user_id = ?", u.TenantID, u.ID).Delete(&model.EmailBinding{}).Error; err != nil {
		return err
	}
	if err := tx.Create(&model.EmailBinding{ID: snowflake.NextID(), TenantID: u.TenantID, UserID: u.ID, Email: email, ProfileRevision: u.EmailRevision + 1}).Error; err != nil {
		if registrationUniqueError(err) {
			return status.Error(codes.AlreadyExists, i18n.Text(ctx, "邮箱已被其他账号绑定", "This email address is linked to another account"))
		}
		return err
	}
	if err := tx.Where("tenant_id = ? AND user_id = ?", u.TenantID, u.ID).Delete(&model.EmailCode{}).Error; err != nil {
		return err
	}
	return tx.Where("tenant_id = ? AND user_id = ?", u.TenantID, u.ID).Delete(&model.EmailFlow{}).Error
}

func (s *EmailLogic) verifyLogin(ctx context.Context, req *types.TokenReq, challenge string) (*jwt.TokenPayload, *model.User, error) {
	if challenge != "" {
		challenge = s.emailHash("challenge", challenge)
	}
	u, _, err := s.consumeFlow(ctx, &authv1.VerifyEmailCodeRequest{Purpose: "login", Account: req.Account, Password: req.Password, Transaction: req.Transaction, Code: req.EmailCode}, challenge)
	if err != nil {
		return nil, nil, err
	}
	l := NewTokenLogic(ctx, s.svcCtx)
	roles, err := l.resolveRoleName(ctx, *u)
	if err != nil {
		return nil, nil, err
	}
	l.GetLoginProtector().ClearFailures(ctx, u.TenantID, u.Account)
	return &jwt.TokenPayload{TenantID: u.TenantID, UserID: u.ID.Int64(), DeptID: u.DeptID.Int64(), RoleID: u.RoleID, RoleName: roles, Account: u.Account, UserName: u.Name, NickName: u.RealName}, u, nil
}

func (s *EmailLogic) verifyFlowResponse(ctx context.Context, req *authv1.VerifyEmailCodeRequest) (*authv1.EmailCodeResponse, error) {
	if req == nil {
		return nil, flowInvalid(ctx)
	}
	if req.Purpose == "login" {
		token, err := NewTokenLogic(ctx, s.svcCtx).Token(&types.TokenReq{Account: req.Account, Password: req.Password, Transaction: req.Transaction, EmailCode: req.Code})
		if err != nil {
			return nil, err
		}
		return &authv1.EmailCodeResponse{Accepted: true, TokenResult: &authv1.TokenResult{AccessToken: token.AccessToken, RefreshToken: token.RefreshToken, TokenType: token.TokenType, ExpiresIn: token.ExpiresIn, License: token.License}}, nil
	}
	_, out, err := s.consumeFlow(ctx, req, "")
	return out, err
}
