// Package logic 提供所有认证入口共享的租户隔离邮箱验证规则。
package logic

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"net/mail"
	"strconv"
	"strings"
	"time"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	"github.com/go-blade/pkg/cache"
	pkgcaptcha "github.com/go-blade/pkg/captcha"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	authmail "github.com/go-blade/services/auth/internal/mail"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/go-blade/services/auth/internal/svc"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// EmailLogic 统一邮箱绑定、验证码与联合认证的业务规则。
type EmailLogic struct{ svcCtx *svc.ServiceContext }

// NewEmailLogic 构造所有认证入口共用的邮箱逻辑。
func NewEmailLogic(sc *svc.ServiceContext) *EmailLogic { return &EmailLogic{svcCtx: sc} }

func emailKey(key string) clause.Eq {
	return clause.Eq{Column: clause.Column{Name: "key"}, Value: key}
}

func emailRateUpsert(now, expiry int64) clause.OnConflict {
	currentExpiry := clause.Column{Table: clause.CurrentTable, Name: "expires_at"}
	currentCount := clause.Column{Table: clause.CurrentTable, Name: "count"}
	updates := clause.Assignments(map[string]any{
		"count":      gorm.Expr("CASE WHEN ? <= ? THEN 1 ELSE ? + 1 END", currentExpiry, now, currentCount),
		"expires_at": gorm.Expr("CASE WHEN ? <= ? THEN ? ELSE ? END", currentExpiry, now, expiry, currentExpiry),
	})
	return clause.OnConflict{Columns: []clause.Column{{Name: "key"}}, DoUpdates: updates}
}

func (s *EmailLogic) mailSender() authmail.Sender {
	if s.svcCtx.MailSender != nil {
		return s.svcCtx.MailSender
	}
	if s.svcCtx.MailClient != nil {
		return authmail.NewSystemSender(s.svcCtx.MailClient)
	}
	return nil
}

func (s *EmailLogic) emailReady(ctx context.Context) error {
	if s.svcCtx.MailClient != nil {
		if s.svcCtx.DB == nil || len(s.svcCtx.Config.Email.HMACSecret) < 32 {
			return status.Error(codes.Unavailable, "邮箱服务未配置")
		}
		available, err := authmail.CheckRuntimeStatus(ctx, s.svcCtx.MailClient)
		if err != nil {
			return status.Error(codes.Unavailable, "邮箱服务暂不可用")
		}
		if !available {
			return status.Error(codes.FailedPrecondition, "邮箱验证码服务未启用")
		}
		return nil
	}
	if !s.svcCtx.Config.Email.Enabled {
		return status.Error(codes.FailedPrecondition, "邮箱验证码服务未启用")
	}
	if s.svcCtx.DB == nil || s.svcCtx.MailSender == nil || len(s.svcCtx.Config.Email.HMACSecret) < 32 {
		return status.Error(codes.Unavailable, "邮箱服务未配置")
	}
	if sender, ok := s.svcCtx.MailSender.(*authmail.SMTPSender); ok && sender.Config.Validate() != nil {
		return status.Error(codes.Unavailable, "邮箱服务未配置")
	}
	return nil
}
func normalizeEmail(raw string) (string, error) {
	normalized := strings.ToLower(strings.TrimSpace(raw))
	parsed, err := mail.ParseAddress(normalized)
	if err != nil || parsed.Address != normalized || len(normalized) > 254 || strings.ContainsAny(normalized, "\r\n") {
		return "", status.Error(codes.InvalidArgument, "邮箱格式无效")
	}
	return normalized, nil
}
func (s *EmailLogic) emailHash(parts ...string) string {
	mac := hmac.New(sha256.New, []byte(s.svcCtx.Config.Email.HMACSecret))
	for _, p := range parts {
		_, _ = fmt.Fprintf(mac, "%d:%s", len(p), p)
	}
	return hex.EncodeToString(mac.Sum(nil))
}
func (s *EmailLogic) emailActor(ctx context.Context, password string) (*model.User, error) {
	c, err := jwt.RequireTenantClaims(ctx)
	if err != nil {
		return nil, err
	}
	var user model.User
	if err := s.svcCtx.DB.WithContext(ctx).Where("tenant_id = ? AND id = ? AND is_deleted = 0 AND status = 1", c.TenantID, c.UserID).First(&user).Error; err != nil {
		return nil, status.Error(codes.PermissionDenied, "账号不可用")
	}
	protector := NewTokenLogic(ctx, s.svcCtx).GetLoginProtector()
	policy := protector.resolvePolicy(ctx, c.TenantID)
	if protector.isLockedWithPolicy(ctx, c.TenantID, user.Account, policy) {
		return nil, status.Error(codes.PermissionDenied, "账号暂时锁定")
	}
	if !user.CheckPassword(password) {
		protector.recordFailureWithPolicy(ctx, c.TenantID, user.Account, policy)
		return nil, status.Error(codes.PermissionDenied, "重新认证失败")
	}
	protector.ClearFailures(ctx, c.TenantID, user.Account)
	return &user, nil
}

type emailConfigLoadPartialError struct {
	enabled bool
	err     error
}

func (e *emailConfigLoadPartialError) Error() string { return e.err.Error() }
func (e *emailConfigLoadPartialError) Unwrap() error { return e.err }

// GetEmailLoginConfig 返回公开邮箱登录、找回密码开关与验证码功能就绪态：
// 通过 pkg/cache 纯 L2（blade:auth:email_cfg:{<tid>}:v1，20s TTL，禁用 L1 与负缓存）缓存探测结果；
// 上游异常严格 fail-closed 且不写入缓存，同时避免逐请求执行 db.PingContext。
func (s *EmailLogic) GetEmailLoginConfig(ctx context.Context, req *authv1.EmailConfigRequest) (*authv1.EmailConfigResponse, error) {
	out := &authv1.EmailConfigResponse{}
	if s == nil || s.svcCtx == nil {
		return out, nil
	}
	out.PasswordEmailRequired = s.svcCtx.Config.Auth.PasswordEmailRequired
	if s.svcCtx.DB == nil || len(s.svcCtx.Config.Email.HMACSecret) < 32 {
		return out, nil
	}

	tid := tenant.FromTenant(ctx)
	key, keyErr := cache.FormatKey("auth", "email_cfg", tid, "v1")
	if keyErr != nil {
		return out, nil
	}

	snap, loadErr := s.svcCtx.EmailLoginConfigCache().GetOrLoad(ctx, key, 0, func(loadCtx context.Context) (svc.EmailLoginConfigSnapshot, error) {
		if readyErr := s.emailReady(loadCtx); readyErr != nil {
			if status.Code(readyErr) == codes.FailedPrecondition {
				return svc.EmailLoginConfigSnapshot{}, nil
			}
			return svc.EmailLoginConfigSnapshot{}, readyErr
		}
		resetEnabled, switchErr := readRuntimeAuthSwitch(loadCtx, s.svcCtx, tid, authv1.PasswordResetEnabled, settings.ReadCached)
		if switchErr != nil {
			return svc.EmailLoginConfigSnapshot{}, &emailConfigLoadPartialError{enabled: true, err: switchErr}
		}
		return svc.EmailLoginConfigSnapshot{
			Enabled:              true,
			PasswordResetEnabled: resetEnabled,
		}, nil
	})
	if loadErr != nil {
		var partial *emailConfigLoadPartialError
		if errors.As(loadErr, &partial) {
			out.Enabled = partial.enabled
		}
		return out, nil
	}

	out.Enabled = snap.Enabled
	out.PasswordResetEnabled = snap.PasswordResetEnabled
	return out, nil
}

type emailRateScope uint8

const (
	emailRateAll emailRateScope = iota
	emailRateAttempts
	emailRateRecipient
)

const (
	emailRecipientWindowSeconds = 60
	emailRateRedisKeyPrefix     = "blade:auth:email_rate:"
)

const emailRateCheckAndIncrLua = `
local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local max_count = tonumber(ARGV[3])
local cur_exp = tonumber(redis.call("HGET", KEYS[1], "expires_at") or "0")
local count
local new_exp
if cur_exp <= now then
    count = 1
    new_exp = now + window
    redis.call("HSET", KEYS[1], "count", count, "expires_at", new_exp)
else
    count = redis.call("HINCRBY", KEYS[1], "count", 1)
    new_exp = cur_exp
end
local ttl = new_exp - now
if ttl < 1 then
    ttl = 1
end
redis.call("EXPIRE", KEYS[1], ttl)
if count > max_count then
    return 0
end
return 1
`

const emailRateReleaseIfMatchesLua = `
local expected = tonumber(ARGV[1])
local cur_exp = tonumber(redis.call("HGET", KEYS[1], "expires_at") or "0")
if cur_exp == expected then
    return redis.call("DEL", KEYS[1])
end
return 0
`

var (
	emailRateCheckAndIncrScript     = zeroredis.NewScript(emailRateCheckAndIncrLua)
	emailRateReleaseIfMatchesScript = zeroredis.NewScript(emailRateReleaseIfMatchesLua)
)

type emailRateLimitRule struct {
	key    string
	window int64
	max    int64
}

func emailRateRedisKey(hashKey string) string {
	return emailRateRedisKeyPrefix + hashKey
}

// emailAttemptRate 仅累计IP和租户的请求保护，不占用邮件发送窗口。
func (s *EmailLogic) emailAttemptRate(ctx context.Context, ip string) error {
	return s.limitEmailRate(ctx, "", ip, emailRateAttempts, time.Now().Unix())
}

func (s *EmailLogic) emailRecipientRate(ctx context.Context, email string, now int64) error {
	return s.limitEmailRate(ctx, email, "", emailRateRecipient, now)
}

// limitEmailRate 区分请求尝试保护与实际收件邮箱的发送频控。
// 生产环境优先使用 Redis ScriptRunCtx (EVALSHA) 原子窗口判定；Redis == nil 时回退数据库行锁以兼容 SQLite 单测。
func (s *EmailLogic) limitEmailRate(ctx context.Context, email, ip string, scope emailRateScope, now int64) error {
	if scope != emailRateRecipient && (ip == "" || len(ip) > 100) {
		return status.Error(codes.InvalidArgument, "缺少可信客户端IP")
	}
	t := tenant.FromTenant(ctx)
	limits := []emailRateLimitRule{
		{s.emailHash(t, "ip", ip), 3600, 20},
		{s.emailHash(t, "tenant"), 3600, 500},
		{s.emailHash(t, "email", email), emailRecipientWindowSeconds, 1},
	}
	if scope == emailRateRecipient {
		limits = limits[2:]
	} else if scope == emailRateAttempts {
		limits = limits[:2]
	}

	if s.svcCtx != nil && s.svcCtx.Redis != nil {
		return s.limitEmailRateRedis(ctx, s.svcCtx.Redis, limits, now)
	}
	if s.svcCtx == nil || s.svcCtx.DB == nil {
		return status.Error(codes.Unavailable, "邮箱频控服务不可用")
	}

	limited := false
	// 写入和判定共享一把行锁，避免绑定完成释放窗口时并发请求读到另一轮计数。
	err := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		for _, limit := range limits {
			row := model.EmailRate{Key: limit.key, TenantID: t, Count: 1, ExpiresAt: now + limit.window}
			if err := tx.Clauses(emailRateUpsert(now, row.ExpiresAt)).Create(&row).Error; err != nil {
				return err
			}
			if err := tx.Where(emailKey(limit.key)).Where("tenant_id = ?", t).First(&row).Error; err != nil {
				return err
			}
			if row.Count > limit.max {
				limited = true
				break
			}
		}
		return nil
	})
	if err != nil {
		return status.Error(codes.Unavailable, "邮箱频控服务不可用")
	}
	if limited {
		return xerr.ToGrpcError(xerr.NewCodeError(xerr.TooManyRequests, "验证码发送过于频繁，请稍后重试"))
	}
	return nil
}

func (s *EmailLogic) limitEmailRateRedis(ctx context.Context, rds *zeroredis.Redis, limits []emailRateLimitRule, now int64) error {
	return limitEmailRateRulesRedis(
		ctx,
		rds,
		limits,
		now,
		status.Error(codes.Unavailable, "邮箱频控服务不可用"),
		xerr.ToGrpcError(xerr.NewCodeError(xerr.TooManyRequests, "验证码发送过于频繁，请稍后重试")),
	)
}

func limitEmailRateRulesRedis(ctx context.Context, rds *zeroredis.Redis, limits []emailRateLimitRule, now int64, unavailableErr, limitedErr error) error {
	nowArg := strconv.FormatInt(now, 10)
	for _, limit := range limits {
		res, err := rds.ScriptRunCtx(
			ctx,
			emailRateCheckAndIncrScript,
			[]string{emailRateRedisKey(limit.key)},
			nowArg,
			strconv.FormatInt(limit.window, 10),
			strconv.FormatInt(limit.max, 10),
		)
		if err != nil {
			return unavailableErr
		}
		allowed := false
		switch v := res.(type) {
		case int64:
			allowed = v == 1
		case int:
			allowed = v == 1
		default:
			return unavailableErr
		}
		if !allowed {
			return limitedErr
		}
	}
	return nil
}

func (s *EmailLogic) readEmailRecipientRateExpiresAt(ctx context.Context, db *gorm.DB, tenantID, recipient string) (int64, error) {
	rateHash := s.emailHash(tenantID, "email", recipient)
	if s.svcCtx != nil && s.svcCtx.Redis != nil {
		raw, err := s.svcCtx.Redis.HgetCtx(ctx, emailRateRedisKey(rateHash), "expires_at")
		if errors.Is(err, zeroredis.Nil) || (err == nil && raw == "") {
			return 0, nil
		}
		if err != nil {
			return 0, err
		}
		exp, parseErr := strconv.ParseInt(raw, 10, 64)
		if parseErr != nil {
			return 0, parseErr
		}
		return exp, nil
	}
	var rate model.EmailRate
	err := db.Where(emailKey(rateHash)).Where("tenant_id = ?", tenantID).First(&rate).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return rate.ExpiresAt, nil
}

func (s *EmailLogic) releaseEmailRecipientRate(ctx context.Context, rateHash string, windowExpiresAt int64) error {
	if s.svcCtx == nil || s.svcCtx.Redis == nil {
		return nil
	}
	_, err := s.svcCtx.Redis.ScriptRunCtx(
		ctx,
		emailRateReleaseIfMatchesScript,
		[]string{emailRateRedisKey(rateHash)},
		strconv.FormatInt(windowExpiresAt, 10),
	)
	return err
}

// SendEmailCode 校验图形验证码、租户和共享频控，绑定用途还要求会话与密码。
func (s *EmailLogic) SendEmailCode(ctx context.Context, req *authv1.SendEmailCodeRequest) (*authv1.EmailCodeResponse, error) {
	if s.svcCtx.Config.Auth.UsesEmailAccount() {
		if req == nil || req.Purpose == "login" {
			return nil, status.Error(codes.FailedPrecondition, "请使用邮箱和密码登录")
		}
		return s.sendFlow(ctx, req)
	}
	if s.svcCtx.Config.Auth.PasswordEmailRequired {
		return s.sendFlow(ctx, req)
	}
	if err := s.emailReady(ctx); err != nil {
		return nil, err
	}
	if req == nil || (req.Purpose != "login" && req.Purpose != "bind") {
		return nil, status.Error(codes.InvalidArgument, "验证码用途无效")
	}
	email, err := normalizeEmail(req.Email)
	if err != nil {
		return nil, err
	}
	pass, err := pkgcaptcha.VerifyCaptcha(ctx, req.CaptchaKey, req.CaptchaCode, true)
	if err != nil {
		return nil, status.Error(codes.Unavailable, "图形验证码服务不可用")
	}
	if !pass {
		return nil, status.Error(codes.InvalidArgument, "图形验证码错误或已使用")
	}
	if err = s.limitEmailRate(ctx, email, req.ClientIp, emailRateAll, time.Now().Unix()); err != nil {
		return nil, err
	}
	var user *model.User
	t := tenant.FromTenant(ctx)
	if req.Purpose == "bind" {
		user, err = s.emailActor(ctx, req.Password)
		if err != nil {
			return nil, err
		}
	} else {
		var binding model.EmailBinding
		e := s.svcCtx.DB.WithContext(ctx).Where("tenant_id = ? AND email = ?", t, email).First(&binding).Error
		if e != nil && !errors.Is(e, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.Unavailable, "邮箱服务不可用")
		}
		if e == nil {
			var u model.User
			e = s.svcCtx.DB.WithContext(ctx).Where("tenant_id = ? AND id = ? AND is_deleted = 0 AND status = 1 AND email_revision = ?", t, binding.UserID, binding.ProfileRevision).First(&u).Error
			if e == nil {
				user = &u
			} else if !errors.Is(e, gorm.ErrRecordNotFound) {
				return nil, status.Error(codes.Unavailable, "邮箱服务不可用")
			}
		}
	}
	key := s.emailHash(t, email, req.Purpose)
	if user == nil {
		if err = s.svcCtx.DB.WithContext(ctx).Where(emailKey(key)).Where("tenant_id = ?", t).Delete(&model.EmailCode{}).Error; err != nil {
			return nil, status.Error(codes.Unavailable, "邮箱服务不可用")
		}
		return &authv1.EmailCodeResponse{Accepted: true}, nil
	}
	n, err := rand.Int(rand.Reader, big.NewInt(1000000))
	if err != nil {
		return nil, status.Error(codes.Internal, "生成验证码失败")
	}
	code := fmt.Sprintf("%06d", n.Int64())
	nonce := make([]byte, 24)
	if _, err = rand.Read(nonce); err != nil {
		return nil, status.Error(codes.Internal, "生成验证码失败")
	}
	row := model.EmailCode{Key: key, TenantID: t, UserID: user.ID, ProfileRevision: user.EmailRevision, Nonce: hex.EncodeToString(nonce), ExpiresAt: time.Now().Add(5 * time.Minute).Unix()}
	row.Digest = s.emailHash(key, row.Nonce, row.UserID.String(), strconv.FormatInt(row.ProfileRevision, 10), code)
	if err = s.svcCtx.DB.WithContext(ctx).Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "key"}}, DoUpdates: clause.AssignmentColumns([]string{"user_id", "profile_revision", "digest", "nonce", "expires_at", "attempts"})}).Create(&row).Error; err != nil {
		return nil, status.Error(codes.Unavailable, "验证码存储不可用")
	}
	mailPurpose := authmail.PurposeLogin
	if req.Purpose == "bind" {
		mailPurpose = authmail.PurposeBindEmail
	}
	deliveryCtx := tenant.WithTenant(ctx, t)
	if s.svcCtx.MailQueue != nil {
		delivery := authmail.Delivery{To: email, Code: code, Purpose: mailPurpose, Failed: func(cleanup context.Context) {
			cleanup = tenant.WithTenant(cleanup, t)
			_ = s.svcCtx.DB.WithContext(cleanup).Where(emailKey(key)).Where("tenant_id = ? AND nonce = ?", t, row.Nonce).Delete(&model.EmailCode{}).Error
			logger.Component("auth.email").Error(cleanup, "email verification delivery failed",
				logger.Event("auth.email.delivery.failed"),
			)
		}}
		if err = s.svcCtx.MailQueue.Submit(deliveryCtx, delivery); err != nil {
			cleanup, done := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			delivery.Failed(cleanup)
			done()
		}
		return &authv1.EmailCodeResponse{Accepted: true}, nil
	}
	sendCtx, cancel := context.WithTimeout(deliveryCtx, authmail.DeliveryTimeout)
	defer cancel()
	if err = authmail.SendWithPurpose(sendCtx, s.mailSender(), email, code, mailPurpose); err != nil {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		_ = s.svcCtx.DB.WithContext(cleanup).Where(emailKey(key)).Where("tenant_id = ? AND nonce = ?", t, row.Nonce).Delete(&model.EmailCode{}).Error
		// 统一受理结果不表示已发送；已配置提供方的投递失败不能泄露账号是否存在。
		logger.Component("auth.email").Error(ctx, "email verification delivery failed",
			logger.Event("auth.email.delivery.failed"),
		)
		return &authv1.EmailCodeResponse{Accepted: true}, nil
	}
	return &authv1.EmailCodeResponse{Accepted: true}, nil
}

// VerifyEmailCode 将失败次数、单次消费及绑定更新放在共享数据库事务中。
func (s *EmailLogic) VerifyEmailCode(ctx context.Context, req *authv1.VerifyEmailCodeRequest) (*authv1.EmailCodeResponse, error) {
	if s.svcCtx.Config.Auth.UsesEmailAccount() {
		if req == nil || req.Purpose == "login" {
			return nil, status.Error(codes.FailedPrecondition, "请使用邮箱和密码登录")
		}
		return s.verifyFlowResponse(ctx, req)
	}
	if s.svcCtx.Config.Auth.PasswordEmailRequired {
		return s.verifyFlowResponse(ctx, req)
	}
	if err := s.emailReady(ctx); err != nil {
		return nil, err
	}
	if req == nil || (req.Purpose != "login" && req.Purpose != "bind") {
		return nil, status.Error(codes.InvalidArgument, "验证码用途无效")
	}
	email, err := normalizeEmail(req.Email)
	if err != nil {
		return nil, err
	}
	if len(req.Code) != 6 {
		return nil, status.Error(codes.InvalidArgument, "验证码错误或已失效")
	}
	key := s.emailHash(tenant.FromTenant(ctx), email, req.Purpose)
	valid := false
	var userID int64
	err = s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var row model.EmailCode
		e := tx.Where(emailKey(key)).Where("tenant_id = ?", tenant.FromTenant(ctx)).First(&row).Error
		if errors.Is(e, gorm.ErrRecordNotFound) {
			return nil
		}
		if e != nil {
			return e
		}
		if req.Purpose == "bind" {
			c := jwt.FromClaims(ctx)
			if c == nil || c.UserID != row.UserID.Int64() || c.TenantID != row.TenantID {
				return status.Error(codes.PermissionDenied, "绑定会话不匹配")
			}
		}
		digest := s.emailHash(key, row.Nonce, row.UserID.String(), strconv.FormatInt(row.ProfileRevision, 10), req.Code)
		if !hmac.Equal([]byte(digest), []byte(row.Digest)) {
			return tx.Model(&model.EmailCode{}).Where(emailKey(key)).Where("tenant_id = ? AND nonce = ?", row.TenantID, row.Nonce).UpdateColumn("attempts", gorm.Expr("attempts + 1")).Error
		}
		consumed := tx.Where(emailKey(key)).Where("tenant_id = ? AND nonce = ? AND digest = ? AND expires_at > ? AND attempts < 5", row.TenantID, row.Nonce, digest, time.Now().Unix()).Delete(&model.EmailCode{})
		if consumed.Error != nil {
			return consumed.Error
		}
		if consumed.RowsAffected != 1 {
			return nil
		}
		var user model.User
		if e = tx.Where("tenant_id = ? AND id = ? AND is_deleted = 0 AND status = 1 AND email_revision = ?", row.TenantID, row.UserID, row.ProfileRevision).First(&user).Error; e != nil {
			if errors.Is(e, gorm.ErrRecordNotFound) {
				return nil
			}
			return e
		}
		if req.Purpose == "login" {
			var count int64
			if e = tx.Model(&model.EmailBinding{}).Where("tenant_id = ? AND user_id = ? AND email = ? AND profile_revision = ?", row.TenantID, row.UserID, email, row.ProfileRevision).Count(&count).Error; e != nil {
				return e
			}
			if count != 1 {
				return nil
			}
		} else {
			var existing model.EmailBinding
			e = tx.Where("tenant_id = ? AND email = ?", row.TenantID, email).First(&existing).Error
			if e != nil && !errors.Is(e, gorm.ErrRecordNotFound) {
				return e
			}
			if e == nil && existing.UserID != row.UserID {
				var owner model.User
				lookup := tx.Where("tenant_id = ? AND id = ? AND is_deleted = 0 AND email_revision = ?", row.TenantID, existing.UserID, existing.ProfileRevision).First(&owner).Error
				if lookup == nil {
					return status.Error(codes.AlreadyExists, "邮箱已被其他账号绑定")
				}
				if !errors.Is(lookup, gorm.ErrRecordNotFound) {
					return lookup
				}
				if e = tx.Delete(&existing).Error; e != nil {
					return e
				}
			}
			if e = tx.Where("tenant_id = ? AND user_id = ?", row.TenantID, row.UserID).Delete(&model.EmailBinding{}).Error; e != nil {
				return e
			}
			updated := tx.Model(&model.User{}).Where("tenant_id = ? AND id = ? AND email_revision = ?", row.TenantID, row.UserID, row.ProfileRevision).UpdateColumn("email_revision", gorm.Expr("email_revision + 1"))
			if updated.Error != nil {
				return updated.Error
			}
			if updated.RowsAffected != 1 {
				return status.Error(codes.Aborted, "账号资料已变化，请重新认证绑定")
			}
			if e = tx.Create(&model.EmailBinding{ID: snowflake.NextID(), TenantID: row.TenantID, Email: email, UserID: row.UserID, ProfileRevision: row.ProfileRevision + 1}).Error; e != nil {
				return e
			}
			if e = tx.Where("tenant_id = ? AND user_id = ?", row.TenantID, row.UserID).Delete(&model.EmailCode{}).Error; e != nil {
				return e
			}
		}
		valid = true
		userID = row.UserID.Int64()
		return nil
	})
	if err != nil {
		if status.Code(err) != codes.Unknown {
			return nil, err
		}
		return nil, status.Error(codes.Unavailable, "邮箱验证暂不可用，请重试")
	}
	if !valid {
		return nil, status.Error(codes.InvalidArgument, "验证码错误或已失效")
	}
	if req.Purpose == "bind" {
		return &authv1.EmailCodeResponse{Accepted: true}, nil
	}
	result, err := NewTokenLogic(ctx, s.svcCtx).IssueForUser(ctx, userID)
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	return &authv1.EmailCodeResponse{Accepted: true, TokenResult: &authv1.TokenResult{AccessToken: result.AccessToken, RefreshToken: result.RefreshToken, TokenType: result.TokenType, ExpiresIn: result.ExpiresIn, License: result.License}}, nil
}

// GetEmailBinding 只回读当前会话有效且未被资料变更撤销的绑定。
func (s *EmailLogic) GetEmailBinding(ctx context.Context, req *authv1.EmailConfigRequest) (*authv1.EmailBindingResponse, error) {
	if err := s.emailReady(ctx); err != nil {
		return nil, err
	}
	c, err := jwt.RequireTenantClaims(ctx)
	if err != nil {
		return nil, err
	}
	var user model.User
	if err := s.svcCtx.DB.WithContext(ctx).Where("tenant_id = ? AND id = ? AND status = 1 AND is_deleted = 0", c.TenantID, c.UserID).First(&user).Error; err != nil {
		return nil, status.Error(codes.PermissionDenied, "账号不可用")
	}
	var binding model.EmailBinding
	err = s.svcCtx.DB.WithContext(ctx).Where("tenant_id = ? AND user_id = ? AND profile_revision = ?", c.TenantID, c.UserID, user.EmailRevision).First(&binding).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return &authv1.EmailBindingResponse{}, nil
	}
	if err != nil {
		return nil, status.Error(codes.Unavailable, "查询邮箱绑定失败")
	}
	return &authv1.EmailBindingResponse{Email: binding.Email}, nil
}

// RemoveEmailBinding 在密码重新认证后撤销绑定与该用户所有未用验证码。
func (s *EmailLogic) RemoveEmailBinding(ctx context.Context, req *authv1.RemoveEmailBindingRequest) (*authv1.EmailBindingResponse, error) {
	if !s.svcCtx.Config.Auth.LegacyUserIdentity || s.svcCtx.Config.Auth.PasswordEmailRequired {
		return nil, status.Error(codes.FailedPrecondition, "不能解绑最后登录凭据，请验证原邮箱后改绑或联系管理员恢复")
	}
	if err := s.emailReady(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "请求不能为空")
	}
	u, err := s.emailActor(ctx, req.Password)
	if err != nil {
		return nil, err
	}
	err = s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		updated := tx.Model(&model.User{}).Where("tenant_id = ? AND id = ? AND email_revision = ?", u.TenantID, u.ID, u.EmailRevision).UpdateColumn("email_revision", gorm.Expr("email_revision + 1"))
		if updated.Error != nil {
			return updated.Error
		}
		if updated.RowsAffected != 1 {
			return status.Error(codes.Aborted, "资料已变化，请重试")
		}
		if e := tx.Where("tenant_id = ? AND user_id = ?", u.TenantID, u.ID).Delete(&model.EmailBinding{}).Error; e != nil {
			return e
		}
		return tx.Where("tenant_id = ? AND user_id = ?", u.TenantID, u.ID).Delete(&model.EmailCode{}).Error
	})
	if err != nil {
		return nil, status.Error(codes.Unavailable, "解绑邮箱失败")
	}
	return &authv1.EmailBindingResponse{}, nil
}
